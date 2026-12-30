//! Publishes a track or subscribes to it with moq-dev/moq, with the library's own defaults.
#[path = "../../common/shm.rs"]
mod shm;

use anyhow::Context;
use moq_net::{Timestamp, Version, datagram, frame::Frame, group, origin, track};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = shm::args();
    let version: Version = format!("moq-transport-{}", args.draft).parse().map_err(anyhow::Error::msg)?;
    if args.role == "pub" { publish(args, version).await } else { subscribe(args, version).await }
}

async fn publish(args: shm::Args, version: Version) -> anyhow::Result<()> {
    let mut config = moq_tokio::listen::Config::default();
    config.bind = Some(format!("[::]:{}", args.port).parse()?);
    config.version = vec![version];
    config.tls.cert = vec![args.cert.clone().into()];
    config.tls.key = vec![args.key.clone().into()];
    let mut listener = config.init(Default::default())?.listen().await?;

    let origin = moq_tokio::origin::spawn_config(origin::Config::default());
    let route = origin.route("bench", origin::RouteOptions::default())?;
    let mut datagrams = None;
    let mut track = None;
    if args.datagrams {
        datagrams = Some(route.broadcast().create_datagrams("data", datagram::Info::default()).context("no track")?);
    } else {
        track = Some(route.broadcast().create_track("data", track::Info::default().with_max_age(None)).context("no track")?);
    }
    route.announce()?;
    let source = origin.consume();
    tokio::spawn(async move {
        while let Ok(request) = listener.accept().await {
            let request = request.with_publisher(&source);
            tokio::spawn(async move {
                match request.ok().await {
                    Ok(session) => {
                        session.closed().await;
                    }
                    Err(e) => eprintln!("A session failed: {e}"),
                }
            });
        }
    });

    shm::wait_for_subscribers(&args).await;
    let mut pace = shm::Pace::new(&args);
    let mut current: Option<group::Producer> = None;
    while let Some((number, payload)) = pace.next(&args).await {
        if let Some(datagrams) = &mut datagrams {
            datagrams.write(datagram::Datagram::new(Timestamp::unscaled(number), payload))?;
            continue;
        }
        let sequence = number / args.group;
        let frame = Frame::new(Timestamp::unscaled(sequence), payload);
        if number % args.group == 0 {
            if let Some(old) = current.take() {
                old.finish_at(sequence)?;
            }
            current = Some(track.as_ref().unwrap().append_group(frame)?);
        } else {
            current.as_mut().unwrap().write_frame(frame)?;
        }
    }
    std::process::exit(0);
}

async fn subscribe(args: shm::Args, version: Version) -> anyhow::Result<()> {
    let args: &'static shm::Args = Box::leak(Box::new(args));
    let mut all = tokio::task::JoinSet::new();
    for index in 0..args.subs {
        all.spawn(read(args, version, index));
    }
    while let Some(result) = all.join_next().await {
        if let Err(e) = result? {
            if !shm::stopped() {
                eprintln!("{e:?}");
            }
        }
    }
    Ok(())
}

async fn read(args: &'static shm::Args, version: Version, index: usize) -> anyhow::Result<()> {
    let sink = moq_tokio::origin::spawn_config(origin::Config::default());
    let mut config = moq_tokio::connect::Config::default();
    config.bind = Some("[::]:0".parse()?);
    config.version = vec![version];
    config.tls.root = vec![args.cert.clone().into()];
    let address = url::Url::parse(&args.address())?;
    let session = config.init(Default::default())?.with_subscriber(sink.clone()).connect(address).await?;

    let consumer = sink.consume();
    let mut following = consumer.follow("bench", None)?;
    let broadcast = following.available().await?.context("The publisher is gone.")?;
    let mut meter = shm::Meter::new(index, args);
    if args.datagrams {
        let mut datagrams = broadcast.datagrams("data")?;
        datagrams.info().await?; // Which is there once the subscription is accepted.
        shm::add(shm::READY, 1);
        while let Some(datagram) = datagrams.recv().await? {
            meter.read(&datagram.payload);
        }
        session.close().await?;
        return Ok(());
    }

    let range = track::Range::ALL.with_order(track::Order::Ascending);
    let mut groups = broadcast.track("data")?.subscribe(range).await?.ordered();
    shm::add(shm::READY, 1);
    while let Some(mut group) = groups.next_group().await? {
        while let Some(frame) = group.read_frame().await? {
            meter.read(&frame.payload);
        }
    }
    session.close().await?;
    Ok(())
}
