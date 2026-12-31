# Benchmarks

These programs compare MoQT.NET with three other MoQT libraries. The figures are in [docs/benchmarks.md](../docs/benchmarks.md).

| Folder | Library | Version | Draft |
|---|---|---|---|
| `dotnet` | MoQT.NET | the source in this repository | 23, also 18 and 22 |
| `moq-dev` | [moq-dev/moq](https://github.com/moq-dev/moq) | commit 26841d7 | 22 |
| `moq-rs` | [cloudflare/moq-rs](https://github.com/cloudflare/moq-rs) | commit f9d1880 | 18 |
| `go` | [mengelbart/moqtransport](https://github.com/mengelbart/moqtransport) | commit 8dcc8d5 | 23 |

Each program does the same: `pub` serves one track, and `sub` has one or more subscribers, each with a connection of its own. The other libraries come from their own repositories when you build.

## Settings

The libraries' defaults differ a lot, so every library gets the same settings, unless a run says otherwise:

| Setting | Value |
|---|---|
| Congestion control | CUBIC, or BBR for a second table |
| What can arrive on a stream before the application reads it | 4 MiB |
| The same for a whole connection | 16 MiB |
| Groups that can be open at once | 1,024 |
| Largest packet | 1,452 bytes |
| Buffers of each UDP socket | 7 MiB for each direction, or what the system allows |

`check.py` looks whether that's true: it reads the first packets of each library's connection and asks its sockets. `readme.py` and `transports.py` start with it, and stop if something differs.

Some things can't be the same:

- mengelbart/moqtransport only has Reno, not CUBIC or BBR.
- The libraries' versions of CUBIC and BBR are their own. moq-dev/moq has version 3 of BBR, and the others have version 1.
- MsQuic's CUBIC, which is MoQT.NET's default, has [a bug](https://github.com/microsoft/msquic/issues/6640): it often speeds up far too quickly after a loss. With 1% loss, it reached about 30 Mbit/s where it should be about 4. So MoQT.NET's figure for live video with loss is better than it should be in the table with the defaults. The other rows have no random loss, or use BBR.
- MoQT.NET's packets have up to 1,472 bytes, and those of mengelbart/moqtransport 1,441.
- MoQT.NET and cloudflare/moq-rs choose AES-256, and the other two AES-128. That's less than 1% of a processor at 1 GB/s.
- The drafts. So MoQT.NET also runs with drafts 22 and 18, next to the library that has the same one.

cloudflare/moq-rs has no options for these settings. `moq-rs/src/connect.rs` makes its connections in that case, with the same QUIC library that it uses itself.

With `--settings defaults`, each library has its own defaults.

## Build

You need Linux on x64, Python 3.10, a C compiler, OpenSSL 3, the .NET 10 SDK, Rust 1.90 and Go 1.25, or newer ones. MsQuic also needs the package `libnuma1`. Then run:

```sh
./build.sh
```

This takes about 10 minutes, nearly all of it for the two Rust programs.

## Run

Nothing here needs root, apart from the optional `cpus.sh`.

| Script | What it does |
|---|---|
| `check.py` | Looks whether the libraries have the same settings, and prints them |
| `readme.py` | The runs behind most tables in docs/benchmarks.md, and the tables |
| `transports.py` | WebTransport against plain QUIC, and datagrams against streams |
| `bench.py` | One run of one library, with any load |
| `missing.py` | Counts the objects that subscribers never got |
| `congestion.py` | Compares CUBIC and BBR in MoQT.NET, also with several connections over one line |
| `cpus.sh` | Gives the publisher and the subscribers processors of their own |

For all tables:

```sh
sudo ./cpus.sh 0-1 2-3
./readme.py run results.jsonl
./readme.py tables results.jsonl
```

The same with one processor for each side:

```sh
sudo ./cpus.sh 0 2
./readme.py run-one results-one.jsonl
./readme.py tables-one results-one.jsonl
```

`cpus.sh` needs cgroup v1. Without it, everything shares all processors, and the figures are different.

For one load, like live video over a line with 20 ms one way, 1% of packets lost, 50 Mbit/s and a buffer of 100 ms:

```sh
./bench.py moqt-net --rate 60 --link 20,1,50,100
./bench.py moqt-net --rate 60 --link 20,1,50,100 --settings bbr
./bench.py moqt-net --rate 60 --link 20,1,50,100 --settings defaults
./congestion.py --link 20,1,50,100 --runs 8 cubic:live
```

With `--transport webtransport`, the subscribers connect like browsers do. With `--datagrams`, each object goes in a datagram:

```sh
./bench.py moqt-net --transport webtransport
./bench.py moqt-net --datagrams --size 160 --group 1 --rate 50
```

`--help` lists the rest.

## How it measures

- The programs count what the application gets, not packets. They share the counts through a file in `/dev/shm`, so nothing is printed or sent during a run.
- Without a rate, the publisher writes as fast as it can, but stays at most 4 MiB ahead of the slowest subscriber. Small objects come with 400 kB and with 1.6 MB, because that matters a lot for them. It starts with one object, and goes on when every subscriber has it, because cloudflare/moq-rs drops what is written before a subscription really runs.
- With a rate, the delay is from when an object was due to when the application gets it. So a publisher that falls behind can't hide it. `late` in the results is the part from before the publisher could write it.
- Every subscriber gets one group after another. MoQT.NET and moq-dev/moq do that themselves, and the programs do it for the other two.
- Datagrams need a rate. The publisher would otherwise wait for lost ones.
- `net/link.c` simulates the line, because not every kernel can do it with `tc`. The same `--seed` gives the same pattern of losses.
- `net/ipv4.c` lets MsQuic and the Rust programs work without IPv6. They always use it, and Go uses IPv4 by itself, so every library runs over IPv4. It also sets the buffers of their sockets.

The shared file is an array of 64-bit numbers:

| Place | Content |
|---|---|
| 0 | How many subscribers are ready |
| 2 | How many objects the publisher has written |
| 4 | 1 ends the programs |
| 5 | How many delays there are |
| 6 | Gaps: objects that weren't the one after the last |
| 7 | 1 if the subscribers should store delays |
| 8 | How many bytes the publisher may be ahead |
| 9 | 1 pauses the publisher |
| 10 | 1 if the subscribers should count different objects |
| 11 | How late the publisher was with all objects together, in nanoseconds |
| 12 | The most that it was late with one |
| 16 + n | Bytes that subscriber n has read |
| 272 + n | Objects that subscriber n has read |
| 528 + n | Different objects that subscriber n has read |
| 784 + n | The number of the first object that subscriber n got |
| 1024 + n | Delay n in nanoseconds, the first 1,048,576 of them |
