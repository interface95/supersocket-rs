//! Server wire compatibility without the optional client or a second KCP implementation.

mod common;

use std::{io, net::SocketAddr, time::Duration};

use common::WAIT;
use supersocket::{
    BoxStream, ListenAddr, Listener,
    kcp::{KcpConfig, KcpHandshake, KcpListener, KcpListenerFactory},
    prelude::*,
    server::ListenerFactory,
};
use tokio::{io::AsyncReadExt, net::UdpSocket, sync::mpsc, time::timeout};

const LOCAL: &str = "127.0.0.1:0";

fn hello(conv: u32) -> [u8; 24] {
    let mut packet = [0; 24];
    packet[..4].copy_from_slice(&conv.to_le_bytes());
    packet[4] = 0x80;
    packet
}

fn push(conv: u32, sn: u32, data: &[u8]) -> Vec<u8> {
    let mut packet = vec![0; 24];
    packet[..4].copy_from_slice(&conv.to_le_bytes());
    packet[4] = 81;
    packet[6..8].copy_from_slice(&128u16.to_le_bytes());
    packet[12..16].copy_from_slice(&sn.to_le_bytes());
    packet[20..24].copy_from_slice(&(data.len() as u32).to_le_bytes());
    packet.extend_from_slice(data);
    packet
}

async fn expect_no_session(listener: &mut KcpListener) {
    assert!(
        timeout(Duration::from_millis(150), listener.accept())
            .await
            .is_err()
    );
}

async fn accept_stream(listener: &mut KcpListener) -> BoxStream {
    let (stream, _) = timeout(WAIT, listener.accept())
        .await
        .expect("missing KCP session")
        .unwrap()
        .expect("KCP listener closed");
    stream
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standard_sessions_are_isolated_by_peer_and_conversation() {
    let (packages, mut received) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .listen_kcp(LOCAL, KcpConfig::default())
        .on_package(move |session, package| {
            let packages = packages.clone();
            async move {
                packages.send((session.id(), session.remote_addr(), package.text))?;
                Ok(())
            }
        })
        .build()
        .unwrap();
    let addresses = server.start().unwrap();
    let [ListenAddr::Other(uri)] = &addresses[..] else {
        panic!("expected a single KCP address");
    };

    let address = uri
        .strip_prefix("kcp://")
        .unwrap()
        .parse::<SocketAddr>()
        .unwrap();
    let alice = UdpSocket::bind(LOCAL).await.unwrap();
    let bob = UdpSocket::bind(LOCAL).await.unwrap();
    let mut ids = Vec::new();
    for (socket, conv, sn, text) in [
        (&alice, 7, 0, "first"),
        (&alice, 8, 0, "second"),
        (&bob, 7, 0, "third"),
        (&alice, 7, 1, "again"),
    ] {
        let packet = push(conv, sn, format!("{text}\r\n").as_bytes());
        socket.send_to(&packet, address).await.unwrap();
        let (id, peer, line) = timeout(WAIT, received.recv()).await.unwrap().unwrap();

        assert_eq!(peer, socket.local_addr().unwrap());
        assert_eq!(line, text);
        ids.push(id);
    }

    assert_ne!(ids[0], ids[1]);
    assert_ne!(ids[0], ids[2]);
    assert_ne!(ids[1], ids[2]);
    assert_eq!(ids[0], ids[3]);
    assert_eq!(server.info().session_count(), 3);
    server.shutdown().await;
}

#[tokio::test]
async fn standard_rejects_malformed_or_noninitial_packets_and_supersocket_hello() {
    let mut listener = KcpListener::bind(LOCAL.parse().unwrap(), KcpConfig::default()).unwrap();
    let client = UdpSocket::bind(LOCAL).await.unwrap();
    client.connect(listener.local_addr()).await.unwrap();
    let mut ack = push(10, 0, b"");
    ack[4] = 82;
    let mut unknown = push(9, 0, b"bad");
    unknown[4] = 0xff;
    let mut truncated = push(11, 0, b"payload");
    truncated.truncate(25);

    for packet in [
        &[0u8; 23][..],
        &ack,
        &unknown,
        &truncated,
        &push(12, 1, b"late"),
        &hello(0),
    ] {
        client.send(packet).await.unwrap();
    }

    expect_no_session(&mut listener).await;

    client.send(&push(13, 0, b"valid")).await.unwrap();
    let mut stream = accept_stream(&mut listener).await;
    let mut bytes = [0; 5];
    timeout(WAIT, stream.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(&bytes, b"valid");
}

#[tokio::test]
async fn supersocket_requires_hello_and_replies_to_retries_with_the_same_conversation() {
    let config = KcpConfig::default().handshake(KcpHandshake::SuperSocket);
    let mut listener = KcpListener::bind(LOCAL.parse().unwrap(), config).unwrap();
    let client = UdpSocket::bind(LOCAL).await.unwrap();
    client.connect(listener.local_addr()).await.unwrap();

    client.send(&push(7, 0, b"early")).await.unwrap();
    client.send(&hello(7)).await.unwrap();
    expect_no_session(&mut listener).await;

    client.send(&hello(0)).await.unwrap();
    let mut stream = accept_stream(&mut listener).await;
    let mut reply = [0; 64];
    let len = timeout(WAIT, client.recv(&mut reply))
        .await
        .unwrap()
        .unwrap();
    let conv = u32::from_le_bytes(reply[..4].try_into().unwrap());

    assert_ne!(conv, 0);
    assert_eq!(&reply[..len], &hello(conv));

    client.send(&hello(0)).await.unwrap();
    let len = timeout(WAIT, client.recv(&mut reply))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(&reply[..len], &hello(conv));
    expect_no_session(&mut listener).await;

    client.send(&push(conv, 0, b"ready")).await.unwrap();
    let mut bytes = [0; 5];
    timeout(WAIT, stream.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(&bytes, b"ready");
}

#[tokio::test]
async fn factory_rejects_invalid_transport_limits() {
    for config in [
        KcpConfig::default().mtu(63),
        KcpConfig::default().max_pending_connections(0),
        KcpConfig::default().handshake_timeout(Duration::ZERO),
        KcpConfig::default().keep_alive(Duration::ZERO),
    ] {
        let factory = KcpListenerFactory::new(LOCAL, config);

        let error = factory
            .bind()
            .err()
            .expect("invalid config bound a listener");

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
}
