//! What the two Rust programs share: the arguments, the shared memory, the pace of the writer and the counting of the reader.
//! The README lists the places in the shared memory.
use std::collections::HashSet;
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicU64, Ordering::*};
use std::thread::sleep;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const READY: usize = 0;
pub const WRITTEN: usize = 2;
pub const STOP: usize = 4;
pub const DELAY_COUNT: usize = 5;
pub const GAPS: usize = 6;
pub const WANTS_DELAYS: usize = 7;
pub const WINDOW: usize = 8;
pub const PAUSE: usize = 9;
pub const WANTS_MISSING: usize = 10;
pub const LATE_SUM: usize = 11;
pub const LATE_MAX: usize = 12;
pub const BYTES_READ: usize = 16;
pub const OBJECTS_READ: usize = 272;
pub const DIFFERENT_OBJECTS: usize = 528;
pub const FIRST_OBJECT: usize = 784;
pub const DELAYS: usize = 1024;
pub const MAX_DELAYS: usize = 1 << 20;

static mut BASE: *const AtomicU64 = std::ptr::null();

pub struct Args {
    pub role: String,
    pub port: u16,
    pub subs: usize,
    pub size: usize,
    pub group: u64,
    pub rate: f64,
    pub draft: String,
    pub cert: String,
    pub key: String,
    /// Whether to connect over WebTransport rather than plain QUIC. The publisher takes both.
    pub web: bool,
    /// Whether each object goes in a datagram rather than in the stream of its group.
    pub datagrams: bool,
    /// None leaves everything at the library's defaults.
    pub settings: Option<Settings>,
}

/// What is the same for every library, so that they can be compared. The README explains them.
pub struct Settings {
    pub stream_window: u32,
    pub connection_window: u32,
    pub streams: u32,
    pub max_packet: u16,
    /// Either cubic or bbr.
    pub congestion: String,
}

impl Args {
    /// Where the subscribers connect to.
    pub fn address(&self) -> String {
        format!("{}://localhost:{}", if self.web { "https" } else { "moqt" }, self.port)
    }
}

/// Reads the arguments and opens the shared memory.
pub fn args() -> Args {
    let all: Vec<String> = std::env::args().collect();
    let find = |name: &str| all.iter().position(|x| *x == format!("--{name}"));
    let get = |name: &str| all[find(name).unwrap_or_else(|| panic!("--{name} is missing")) + 1].clone();
    let settings = find("congestion").map(|_| Settings {
        stream_window: get("stream-window").parse().unwrap(),
        connection_window: get("connection-window").parse().unwrap(),
        streams: get("streams").parse().unwrap(),
        max_packet: get("max-packet").parse().unwrap(),
        congestion: get("congestion"),
    });
    let file = std::fs::OpenOptions::new().read(true).write(true).open(get("shm")).unwrap();
    let protection = libc::PROT_READ | libc::PROT_WRITE;
    unsafe {
        let start = libc::mmap(std::ptr::null_mut(), 8 * (DELAYS + MAX_DELAYS), protection, libc::MAP_SHARED, file.as_raw_fd(), 0);
        assert_ne!(start, libc::MAP_FAILED);
        BASE = start as *const AtomicU64;
    }
    Args {
        role: all[1].clone(),
        port: get("port").parse().unwrap(),
        subs: get("subs").parse().unwrap(),
        size: get("size").parse().unwrap(),
        group: get("group").parse().unwrap(),
        rate: get("rate").parse().unwrap(),
        draft: get("draft"),
        cert: get("cert"),
        key: get("key"),
        web: get("transport") == "webtransport",
        datagrams: get("datagrams") == "1",
        settings,
    }
}

fn at(place: usize) -> &'static AtomicU64 {
    unsafe { &*BASE.add(place) }
}

pub fn get(place: usize) -> u64 {
    at(place).load(Acquire)
}

pub fn set(place: usize, value: u64) {
    at(place).store(value, Release)
}

pub fn add(place: usize, value: u64) -> u64 {
    at(place).fetch_add(value, AcqRel)
}

pub fn stopped() -> bool {
    get(STOP) != 0
}

/// Nanoseconds since 1970, the same clock in both programs.
pub fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos() as u64
}

pub async fn wait_for_subscribers(args: &Args) {
    while get(READY) < args.subs as u64 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await; // So that every subscription is running.
}

/// Says when to write each object: at a fixed rate, or as fast as the subscribers read.
pub struct Pace {
    number: u64,
    slowest: u64,
    window: u64,
    start: u64,
    payload: Vec<u8>,
}

impl Pace {
    pub fn new(args: &Args) -> Self {
        Self { number: 0, slowest: 0, window: get(WINDOW), start: now(), payload: vec![7; args.size] }
    }

    /// Waits until the next object is due, and puts the time and its number into it. None at the end.
    /// This blocks the thread, which is the main one, where the runtime doesn't run anything else.
    pub fn next(&mut self, args: &Args) -> Option<(u64, bytes::Bytes)> {
        while get(PAUSE) != 0 && !stopped() {
            sleep(Duration::from_millis(5));
        }

        // The delays are from when the object was due, because a publisher that falls behind would hide them otherwise.
        let time;
        if args.rate > 0.0 {
            time = self.start + (self.number as f64 / args.rate * 1e9) as u64;
            sleep(Duration::from_nanos(time.saturating_sub(now())));
            let late = now().saturating_sub(time);
            add(LATE_SUM, late);
            set(LATE_MAX, get(LATE_MAX).max(late));
        } else {
            let needed = (self.number + 1) * args.size as u64;
            // Only one object until all subscribers have it. moq-rs drops what is written before a subscription really runs, and that
            // would count as unread until the end.
            let must_wait = |slowest: u64| (slowest == 0 && self.number > 0) || needed - slowest > self.window;
            while must_wait(self.slowest) && !stopped() {
                self.slowest = (0..args.subs).map(|i| get(BYTES_READ + i)).min().unwrap();
                if must_wait(self.slowest) {
                    sleep(Duration::from_millis(1));
                }
            }
            time = now();
        }

        if stopped() {
            return None;
        }
        self.payload[..8].copy_from_slice(&time.to_le_bytes());
        self.payload[8..16].copy_from_slice(&self.number.to_le_bytes());
        self.number += 1;
        set(WRITTEN, self.number);
        // The libraries keep the object, so each one needs memory of its own.
        Some((self.number - 1, bytes::Bytes::copy_from_slice(&self.payload)))
    }
}

/// Counts what one subscriber gets.
pub struct Meter {
    index: usize,
    size: usize,
    next: u64,
    bytes: u64,
    objects: u64,
    wants_delays: bool,
    numbers: Option<HashSet<u64>>,
}

impl Meter {
    pub fn new(index: usize, args: &Args) -> Self {
        let numbers = (get(WANTS_MISSING) == 1).then(HashSet::new);
        Self { index, size: args.size, next: 0, bytes: 0, objects: 0, wants_delays: get(WANTS_DELAYS) == 1, numbers }
    }

    pub fn read(&mut self, payload: &[u8]) {
        let value = |start: usize| u64::from_le_bytes(payload[start..start + 8].try_into().unwrap());
        if self.wants_delays {
            let delay = now() - value(0);
            let place = add(DELAY_COUNT, 1) as usize;
            if place < MAX_DELAYS {
                set(DELAYS + place, delay);
            }
        }

        let number = value(8);
        if number != self.next || payload.len() != self.size {
            add(GAPS, 1);
        }
        if let Some(numbers) = &mut self.numbers {
            if numbers.is_empty() {
                set(FIRST_OBJECT + self.index, number);
            }
            numbers.insert(number);
            set(DIFFERENT_OBJECTS + self.index, numbers.len() as u64);
        }
        self.next = number + 1;
        self.bytes += payload.len() as u64;
        self.objects += 1;
        set(BYTES_READ + self.index, self.bytes);
        set(OBJECTS_READ + self.index, self.objects);
    }
}
