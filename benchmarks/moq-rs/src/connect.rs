//! Connects and listens. With the library's own code, its defaults can't be changed, but its sessions take any connection of quinn, which is
//! what the library uses too. So with settings, the connections are made here.
use crate::shm::{Args, Settings};
use moq_native_ietf::{quic, tls};
use moq_transport::session::transport::Session;
use moq_transport::session::Transport;
use moq_transport::setup::{DraftVersion, SUPPORTED_ALPNS};
use quinn::congestion::{BbrConfig, CubicConfig};
use quinn::crypto::rustls::{HandshakeData, QuicClientConfig, QuicServerConfig};
use std::sync::Arc;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use web_transport_quinn::proto::{ConnectRequest, ConnectResponse};

fn transport_config(settings: &Settings) -> Arc<quinn::TransportConfig> {
    let mut packets = quinn::MtuDiscoveryConfig::default();
    packets.upper_bound(settings.max_packet);
    let mut config = quinn::TransportConfig::default();
    config.stream_receive_window(settings.stream_window.into());
    config.receive_window(settings.connection_window.into());
    config.send_window(settings.connection_window.into());
    config.max_concurrent_uni_streams(settings.streams.into());
    config.mtu_discovery_config(Some(packets));
    match settings.congestion.as_str() {
        "cubic" => config.congestion_controller_factory(Arc::new(CubicConfig::default())),
        "bbr" => config.congestion_controller_factory(Arc::new(BbrConfig::default())),
        other => panic!("There is no {other}."),
    };
    Arc::new(config)
}

fn address(args: &Args) -> url::Url {
    url::Url::parse(&args.address()).unwrap()
}

/// Gives the sessions as they come in.
pub fn listen(args: &Args) -> anyhow::Result<UnboundedReceiver<(Session, Transport)>> {
    let certificate = tls::Args {
        cert: vec![args.cert.clone().into()],
        key: vec![args.key.clone().into()],
        root: vec![args.cert.clone().into()],
        disable_verify: false,
    }
    .load()?;
    let bind = format!("[::]:{}", args.port).parse()?;
    let (sender, sessions) = unbounded_channel();
    let Some(settings) = &args.settings else {
        let mut server = quic::Endpoint::new(quic::Config::new(bind, None, certificate)?)?.server.unwrap();
        tokio::spawn(async move {
            while let Some((session, info)) = server.accept().await {
                let _ = sender.send((session, info.transport));
            }
        });
        return Ok(sessions);
    };

    let mut security = certificate.server.unwrap();
    security.alpn_protocols = [web_transport_quinn::ALPN].iter().chain(SUPPORTED_ALPNS).map(|name| name.as_bytes().to_vec()).collect();
    let mut config = quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(security)?));
    config.transport_config(transport_config(settings));
    let endpoint = quinn::Endpoint::server(config, bind)?;
    let url = address(args);
    tokio::spawn(async move {
        while let Some(incoming) = endpoint.accept().await {
            let (sender, url) = (sender.clone(), url.clone());
            tokio::spawn(async move {
                match accept(incoming, url).await {
                    Ok(session) => drop(sender.send(session)),
                    Err(e) => eprintln!("A connection failed: {e}"),
                }
            });
        }
    });
    Ok(sessions)
}

async fn accept(incoming: quinn::Incoming, url: url::Url) -> anyhow::Result<(Session, Transport)> {
    let connection = incoming.await?;
    let handshake = connection.handshake_data().unwrap().downcast::<HandshakeData>().unwrap();
    if handshake.protocol.as_deref() != Some(web_transport_quinn::ALPN.as_bytes()) {
        return Ok((web_transport_quinn::Session::raw(connection, url, ConnectResponse::default()).into(), Transport::RawQuic));
    }
    let request = web_transport_quinn::Request::accept(connection).await?;
    let session = request.respond(ConnectResponse::OK.with_protocol(DraftVersion::Draft18.alpn_str())).await?;
    Ok((session.into(), Transport::WebTransport))
}

pub async fn connect(args: &Args) -> anyhow::Result<(Session, Transport)> {
    let certificate = tls::Args { root: vec![args.cert.clone().into()], ..Default::default() }.load()?;
    let bind = "[::]:0".parse()?;
    let url = address(args);
    let Some(settings) = &args.settings else {
        let endpoint = quic::Endpoint::new(quic::Config::new(bind, None, certificate)?)?;
        let (session, _, transport) = endpoint.client.connect(&url, None).await?;
        return Ok((session, transport));
    };

    let mut security = certificate.client;
    let draft = DraftVersion::Draft18.alpn_str();
    security.alpn_protocols = vec![if args.web { web_transport_quinn::ALPN } else { draft }.as_bytes().to_vec()];
    let mut config = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(security)?));
    config.transport_config(transport_config(settings));
    let endpoint = quinn::Endpoint::client(bind)?;
    let server = tokio::net::lookup_host(("localhost", args.port)).await?.next().unwrap();
    let connection = endpoint.connect_with(config, server, "localhost")?.await?;
    if args.web {
        let request = ConnectRequest::new(url).with_protocol(draft);
        return Ok((web_transport_quinn::Session::connect(connection, request).await?.into(), Transport::WebTransport));
    }
    Ok((web_transport_quinn::Session::raw(connection, url, ConnectResponse::default()).into(), Transport::RawQuic))
}
