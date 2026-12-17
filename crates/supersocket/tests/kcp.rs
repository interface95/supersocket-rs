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
use tokio::{
    io::AsyncReadExt,
    net::UdpSocket,
    sync::mpsc,
    time::{Instant, timeout},
};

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

/// A segment without data, such as a window probe (83) or a window size (84).
fn control(conv: u32, cmd: u8) -> [u8; 24] {
    let mut packet = [0; 24];
    packet[..4].copy_from_slice(&conv.to_le_bytes());
    packet[4] = cmd;
    packet[6..8].copy_from_slice(&128u16.to_le_bytes());
    packet
}

fn window_probe(conv: u32) -> [u8; 24] {
    control(conv, 83)
}

async fn receive(socket: &UdpSocket) -> Vec<u8> {
    let mut packet = [0; 2048];
    let len = timeout(WAIT, socket.recv(&mut packet))
        .await
        .expect("missing datagram")
        .unwrap();
    packet[..len].to_vec()
}

/// The reply to a hello: the assigned conversation, then a window probe that uses it.
async fn receive_reply(socket: &UdpSocket) -> u32 {
    let reply = receive(socket).await;
    let conv = u32::from_le_bytes(reply[..4].try_into().unwrap());

    assert_ne!(conv, 0);
    assert_eq!(reply, hello(conv));
    assert_eq!(receive(socket).await, window_probe(conv));
    conv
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

    // The listener replies while it accepts, but a hello alone opens no session.
    let mut accepting = Box::pin(accept_stream(&mut listener));
    let replies = async {
        client.send(&hello(0)).await.unwrap();
        let conv = receive_reply(&client).await;
        client.send(&hello(0)).await.unwrap();
        (conv, receive_reply(&client).await)
    };
    let (conv, retried) = tokio::select! {
        _ = &mut accepting => panic!("a hello opened a session"),
        conv = replies => conv,
    };

    assert_eq!(retried, conv);
    client.send(&push(conv, 0, b"ready")).await.unwrap();
    let mut stream = accepting.await;
    let mut bytes = [0; 5];
    timeout(WAIT, stream.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(&bytes, b"ready");
}

#[tokio::test]
async fn only_the_assigned_conversation_from_the_same_address_opens_a_session() {
    let config = KcpConfig::default().handshake(KcpHandshake::SuperSocket);
    let mut listener = KcpListener::bind(LOCAL.parse().unwrap(), config).unwrap();
    let client = UdpSocket::bind(LOCAL).await.unwrap();
    client.connect(listener.local_addr()).await.unwrap();
    let mut accepting = Box::pin(accept_stream(&mut listener));

    client.send(&hello(0)).await.unwrap();
    let conv = tokio::select! {
        _ = &mut accepting => panic!("a hello opened a session"),
        conv = receive_reply(&client) => conv,
    };
    client.send(&push(conv ^ 1, 0, b"wrong")).await.unwrap();

    // The listener routes datagrams in order, so this reply follows the wrong conversation.
    client.send(&hello(0)).await.unwrap();
    let retried = tokio::select! {
        _ = &mut accepting => panic!("a wrong conversation opened a session"),
        conv = receive_reply(&client) => conv,
    };

    assert_eq!(retried, conv);
    client.send(&push(conv, 0, b"ready")).await.unwrap();
    let mut stream = accepting.await;
    let mut bytes = [0; 5];
    timeout(WAIT, stream.read_exact(&mut bytes))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(&bytes, b"ready");
    expect_no_session(&mut listener).await;
}

#[tokio::test]
async fn an_unconfirmed_hello_gets_no_session_and_only_four_probes() {
    // The last probe goes out a quarter of this before the reply expires, which leaves a slow
    // runner room.
    let handshake_timeout = Duration::from_millis(600);
    let config = KcpConfig::default()
        .handshake(KcpHandshake::SuperSocket)
        .handshake_timeout(handshake_timeout);
    let mut listener = KcpListener::bind(LOCAL.parse().unwrap(), config).unwrap();

    // Stands in for the owner of a forged source address: it never uses the reply.
    let victim = UdpSocket::bind(LOCAL).await.unwrap();
    victim.connect(listener.local_addr()).await.unwrap();

    victim.send(&hello(0)).await.unwrap();
    let observed = async {
        let conv = receive_reply(&victim).await;
        let replied = Instant::now();
        let mut repeated = Vec::new();
        for _ in 0..3 {
            assert_eq!(receive(&victim).await, window_probe(conv));
            repeated.push(replied.elapsed());
        }

        let mut packet = [0; 64];
        let more = timeout(handshake_timeout * 2, victim.recv(&mut packet)).await;
        (repeated, more)
    };
    let (repeated, more) = tokio::select! {
        _ = listener.accept() => panic!("an unconfirmed hello opened a session"),
        observed = observed => observed,
    };

    // Repeated after a quarter, a half and three quarters of the handshake timeout.
    for (quarter, elapsed) in (1..).zip(repeated) {
        assert!(
            elapsed >= handshake_timeout * (2 * quarter - 1) / 8,
            "{elapsed:?}"
        );
    }

    assert!(more.is_err(), "unexpected datagram: {more:?}");
}

#[tokio::test]
async fn an_echo_service_at_a_forged_address_cannot_confirm_its_id() {
    // Leaves a slow runner room to send the last probe before the reply expires.
    let handshake_timeout = Duration::from_millis(600);
    let config = KcpConfig::default()
        .handshake(KcpHandshake::SuperSocket)
        .handshake_timeout(handshake_timeout);
    let mut listener = KcpListener::bind(LOCAL.parse().unwrap(), config).unwrap();

    // A UDP echo service stands at the source of a forged hello: it returns every datagram.
    let reflector = UdpSocket::bind(LOCAL).await.unwrap();
    reflector.connect(listener.local_addr()).await.unwrap();

    reflector.send(&hello(0)).await.unwrap();
    let echoing = async {
        let mut received = Vec::new();
        let mut packet = [0; 2048];
        // Every ID offered for the hello expires within two handshake timeouts.
        let end = Instant::now() + handshake_timeout * 3;
        while let Ok(length) = tokio::time::timeout_at(end, reflector.recv(&mut packet)).await {
            let datagram = &packet[..length.unwrap()];
            reflector.send(datagram).await.unwrap();
            received.push(datagram.to_vec());
        }
        received
    };
    let received = tokio::select! {
        _ = listener.accept() => panic!("an echoed datagram opened a session"),
        received = echoing => received,
    };

    // The reply and all four window probes, and nothing in answer to the echoes.
    let conv = u32::from_le_bytes(received[0][..4].try_into().unwrap());
    let probe = window_probe(conv);
    assert_eq!(received, [&hello(conv), &probe, &probe, &probe, &probe]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_first_peer_that_misses_all_but_the_last_probe_is_greeted() {
    // Leaves a slow runner room to send the last probe before the reply expires.
    let config = KcpConfig::default()
        .handshake(KcpHandshake::SuperSocket)
        .handshake_timeout(Duration::from_millis(800));
    let listener = KcpListener::bind(LOCAL.parse().unwrap(), config).unwrap();
    let address = listener.local_addr();
    let server = Server::builder(LineFilter::default)
        .listener(listener)
        .on_connected(async |session| {
            let _ = session.send("welcome\r\n").await;
        })
        .build()
        .unwrap();
    server.start().unwrap();

    // A third-party client with a server-first protocol: it sends nothing until it is
    // greeted. It misses the window probe after the reply and the next two, and its KCP engine
    // answers the last one with its window size.
    let client = UdpSocket::bind(LOCAL).await.unwrap();
    client.connect(address).await.unwrap();

    client.send(&hello(0)).await.unwrap();
    let conv = receive_reply(&client).await;

    // The three repeats of the probe that came with the reply.
    for _ in 0..3 {
        assert_eq!(receive(&client).await, window_probe(conv));
    }

    // The route opens while `accept` waits, so `accept` returns it without a check, however late
    // it wakes up. A check would send a window probe that this test would take for the greeting.
    client.send(&control(conv, 84)).await.unwrap();
    let greeting = receive(&client).await;

    assert_eq!(greeting[..4], conv.to_le_bytes());
    assert_eq!(greeting[4], 81);
    assert_eq!(greeting[12..16], [0; 4]);
    assert_eq!(&greeting[24..], b"welcome\r\n");
    assert_eq!(server.info().session_count(), 1);

    // Acknowledge the greeting so that closing the session does not wait for it.
    let mut ack = control(conv, 82);
    ack[8..12].copy_from_slice(&greeting[8..12]);
    ack[16..20].copy_from_slice(&1u32.to_le_bytes());
    client.send(&ack).await.unwrap();
    timeout(WAIT, server.shutdown()).await.unwrap();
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
