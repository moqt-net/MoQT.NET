//! Publishes a track or subscribes to it with cloudflare/moq-rs, with the library's own defaults.
#[path = "../../common/shm.rs"]
mod shm;

use moq_native_ietf::{quic, tls};
use moq_transport::coding::TrackNamespace;
use moq_transport::data::ObjectStatus;
use moq_transport::serve::{Datagram, Subgroup, SubgroupWriter, Track, TrackReaderMode, Tracks, TracksReader};
use moq_transport::session::{Publisher, Session, Subscriber};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = shm::args();
    assert_eq!(args.draft, "18", "The library only has draft 18.");
    if args.role == "pub" {
        publish(args).await
    } else {
        subscribe(args).await
    }
}

fn namespace() -> TrackNamespace {
    TrackNamespace::from_utf8_path("bench")
}

async fn publish(args: shm::Args) -> anyhow::Result<()> {
    let certificate = tls::Args {
        cert: vec![args.cert.clone().into()],
        key: vec![args.key.clone().into()],
        root: vec![args.cert.clone().into()],
        disable_verify: false,
    }
    .load()?;
    let config = quic::Config::new(format!("[::]:{}", args.port).parse()?, None, certificate)?;
    let mut server = quic::Endpoint::new(config)?.server.unwrap();
    let (mut tracks, _requests, reader) = Tracks { namespace: namespace() }.produce();
    let track = tracks.create("data").unwrap();
    let (mut subgroups, mut datagrams) = if args.datagrams { (None, Some(track.datagrams()?)) } else { (Some(track.subgroups()?), None) };
    tokio::spawn(async move {
        while let Some((connection, info)) = server.accept().await {
            let reader = reader.clone();
            tokio::spawn(async move {
                let result = async {
                    let (session, publisher, _) = Session::accept(connection, None, info.transport).await?;
                    tokio::select! {
                        result = session.run() => anyhow::Ok(result?),
                        _ = serve(publisher.unwrap(), reader) => Ok(()),
                    }
                };
                report(result.await);
            });
        }
    });

    shm::wait_for_subscribers(&args).await;
    let mut pace = shm::Pace::new(&args);
    let mut current: Option<SubgroupWriter> = None;
    while let Some((number, payload)) = pace.next(&args).await {
        if let Some(datagrams) = &mut datagrams {
            let (status, extension_headers) = (ObjectStatus::NormalObject, Default::default());
            datagrams.write(Datagram {
                group_id: number,
                object_id: 0,
                priority: 128,
                status,
                end_of_group: true,
                payload,
                extension_headers,
            })?;
            continue;
        }
        if number % args.group == 0 {
            if let Some(old) = current.take() {
                old.finish()?;
            }
            current =
                Some(subgroups.as_mut().unwrap().create(Subgroup { group_id: number / args.group, subgroup_id: 0, priority: 128 })?);
        }
        current.as_mut().unwrap().write(payload)?;
    }
    std::process::exit(0);
}

async fn serve(mut publisher: Publisher, reader: TracksReader) {
    while let Some(subscription) = publisher.subscribed().await {
        let reader = reader.clone();
        tokio::spawn(async move { report(Publisher::serve_subscribe(subscription, reader).await) });
    }
}

fn report<E: std::fmt::Display>(result: Result<(), E>) {
    if let Err(e) = result {
        if !shm::stopped() {
            eprintln!("{e}");
        }
    }
}

async fn subscribe(args: shm::Args) -> anyhow::Result<()> {
    let args: &'static shm::Args = Box::leak(Box::new(args));
    let mut all = tokio::task::JoinSet::new();
    for index in 0..args.subs {
        all.spawn(read(args, index));
    }
    while let Some(result) = all.join_next().await {
        report(result?);
    }
    Ok(())
}

async fn read(args: &'static shm::Args, index: usize) -> anyhow::Result<()> {
    let certificate = tls::Args { root: vec![args.cert.clone().into()], ..Default::default() }.load()?;
    let endpoint = quic::Endpoint::new(quic::Config::new("[::]:0".parse()?, None, certificate)?)?;
    let address = url::Url::parse(&args.address())?;
    let (connection, _, transport) = endpoint.client.connect(&address, None).await?;
    let (session, mut subscriber) = Subscriber::connect(connection, transport).await?;
    tokio::spawn(async move { report(session.run().await) });

    let (writer, reader) = Track::new(namespace(), "data").produce();
    let _subscription = subscriber.subscribe_open(writer).await?;
    shm::add(shm::READY, 1);
    let mut meter = shm::Meter::new(index, args);
    let mut groups = match reader.mode().await? {
        TrackReaderMode::Subgroups(groups) => groups,
        TrackReaderMode::Datagrams(mut datagrams) => {
            while let Some(datagram) = datagrams.read().await? {
                meter.read(&datagram.payload);
            }
            return Ok(());
        }
        _ => anyhow::bail!("The track comes in another way."),
    };
    while let Some(mut group) = groups.next().await? {
        while let Some(payload) = group.read_next().await? {
            meter.read(&payload);
        }
    }
    Ok(())
}
