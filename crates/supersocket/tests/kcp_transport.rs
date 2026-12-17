//! End-to-end reliable streams over UDP.

mod common;

use std::{net::SocketAddr, time::Duration};

use common::WAIT;
use supersocket::{
    kcp::{KcpConfig, KcpConnector, KcpHandshake, KcpListener},
    prelude::*,
};
use tokio::{net::UdpSocket, time::timeout};

fn echo(config: KcpConfig) -> (Server<TextPackage>, SocketAddr) {
    let listener = KcpListener::bind("127.0.0.1:0".parse().unwrap(), config).unwrap();
    let addr = listener.local_addr();
    let server = Server::builder(LineFilter::default)
        .listener(listener)
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .build()
        .unwrap();
    server.start().unwrap();
    (server, addr)
}

async fn receive(client: &mut EasyClient<TextPackage>, expected: &str) {
    let reply = timeout(WAIT, client.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reply.text.len(), expected.len());
    assert_eq!(reply.text, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_modes_preserve_framing_and_reuse_the_client_builder() {
    for mode in [KcpHandshake::Standard, KcpHandshake::SuperSocket] {
        let config = KcpConfig::default().handshake(mode).mtu(1200);
        let (server, addr) = echo(config.clone());
        let clients = EasyClient::builder(LineFilter::default).transport(KcpConnector::new(config));
        let mut a = clients.connect(addr).await.unwrap();
        let mut b = clients.connect(addr).await.unwrap();
        assert_eq!(a.peer_addr(), Some(addr));
        assert_ne!(a.local_addr(), b.local_addr());

        a.send("first\r\nse").await.unwrap();
        b.send("other\r\n").await.unwrap();
        receive(&mut a, "first").await;
        receive(&mut b, "other").await;
        let body = "x".repeat(70_000);
        a.send(format!("cond\r\n{body}\r\n")).await.unwrap();
        receive(&mut a, "second").await;
        receive(&mut a, &body).await;
        assert_eq!(server.info().session_count(), 2);
        timeout(WAIT, server.shutdown()).await.unwrap();
        timeout(WAIT, a.close()).await.unwrap();
        timeout(WAIT, b.close()).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn supersocket_can_reconnect_from_the_same_local_port() {
    let config = KcpConfig::default().handshake(KcpHandshake::SuperSocket);
    let (server, addr) = echo(config.clone());
    let mut first = EasyClient::builder(LineFilter::default)
        .transport(KcpConnector::new(config.clone()))
        .connect(addr)
        .await
        .unwrap();
    first.send("old\r\n").await.unwrap();
    receive(&mut first, "old").await;
    let local = first.local_addr().unwrap();
    timeout(WAIT, first.close()).await.unwrap();

    let mut second = EasyClient::builder(LineFilter::default)
        .transport(KcpConnector::new(config).local_addr(local))
        .connect(addr)
        .await
        .unwrap();
    second.send("new\r\n").await.unwrap();
    receive(&mut second, "new").await;
    assert_eq!(server.info().session_count(), 2);
    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test]
async fn oversized_first_datagrams_cannot_open_a_session() {
    use supersocket::Listener;

    let mut listener =
        KcpListener::bind("127.0.0.1:0".parse().unwrap(), KcpConfig::default()).unwrap();
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut packet = vec![1u8; 1401];
    packet[..24].fill(0);
    packet[0] = 1;
    packet[4] = 81;
    packet[20..24].copy_from_slice(&1377u32.to_le_bytes());
    peer.send_to(&packet, listener.local_addr()).await.unwrap();

    assert!(
        timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_queued_hello_does_not_succeed_before_acceptance() {
    use supersocket::Listener;

    // Also the epoch of the IDs: the confirmation must arrive within one to two of these.
    let handshake_timeout = Duration::from_millis(300);
    let config = KcpConfig::default()
        .handshake(KcpHandshake::SuperSocket)
        .handshake_timeout(handshake_timeout)
        .max_pending_connections(1);
    let mut listener = KcpListener::bind("127.0.0.1:0".parse().unwrap(), config).unwrap();
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    peer.connect(listener.local_addr()).await.unwrap();
    // Start the router and cancel the first accept.
    assert!(
        timeout(Duration::from_millis(10), listener.accept())
            .await
            .is_err()
    );
    let mut hello = [0; 24];
    hello[4] = 0x80;
    peer.send(&hello).await.unwrap();
    let mut response = [0; 24];

    assert!(
        timeout(
            handshake_timeout + Duration::from_millis(50),
            peer.recv(&mut response)
        )
        .await
        .is_err()
    );

    // The hello has expired by now, so accepting does not answer it either.
    let (accepted, replied) = tokio::join!(
        timeout(Duration::from_millis(40), listener.accept()),
        timeout(Duration::from_millis(40), peer.recv(&mut response)),
    );
    assert!(accepted.is_err());
    assert!(replied.is_err());

    peer.send(&hello).await.unwrap();
    let confirming = async {
        assert_eq!(
            timeout(WAIT, peer.recv(&mut response))
                .await
                .unwrap()
                .unwrap(),
            24
        );
        assert_ne!(&response[..4], &[0; 4]);

        // A window probe that uses the assigned conversation follows the reply.
        let mut probe = [0; 24];
        assert_eq!(
            timeout(WAIT, peer.recv(&mut probe)).await.unwrap().unwrap(),
            24
        );
        assert_eq!(probe[..4], response[..4]);
        assert_eq!(probe[4], 83);

        // The session opens only when the peer answers with the same conversation.
        probe[4] = 84;
        peer.send(&probe).await.unwrap();
    };
    let (accepted, ()) = tokio::join!(timeout(WAIT, listener.accept()), confirming);
    let (_stream, info) = accepted.unwrap().unwrap().unwrap();
    assert_eq!(info.remote_addr(), peer.local_addr().unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_segments_of_a_closed_supersocket_session_do_not_reopen_it() {
    use supersocket::CloseReason;
    use tokio::sync::mpsc;

    let config = KcpConfig::default().handshake(KcpHandshake::SuperSocket);
    let listener = KcpListener::bind("127.0.0.1:0".parse().unwrap(), config.clone()).unwrap();
    let addr = listener.local_addr();
    let (connected, mut connections) = mpsc::unbounded_channel();
    let (builder, mut reasons) = common::track_close_reasons(
        Server::builder(LineFilter::default)
            .listener(listener)
            .on_connected(move |session| {
                let connected = connected.clone();
                async move {
                    let _ = connected.send(());
                    // Closing waits until the client acknowledges this, and its route closes
                    // with the session.
                    let _ = session.send("rejected\r\n").await;
                    session.close(CloseReason::Rejected);
                }
            }),
    );
    let server = builder.build().unwrap();
    server.start().unwrap();
    let mut client = EasyClient::builder(LineFilter::default)
        .transport(KcpConnector::new(config))
        .connect(addr)
        .await
        .unwrap();
    receive(&mut client, "rejected").await;
    timeout(WAIT, connections.recv()).await.unwrap();
    assert_eq!(
        common::next_reason(&mut reasons).await,
        CloseReason::Rejected
    );

    // The closed session never acknowledges this first segment, so KCP retransmits it while
    // the conversation ID would still be valid.
    client.send("hello\r\n").await.unwrap();

    assert!(
        timeout(Duration::from_secs(1), connections.recv())
            .await
            .is_err(),
        "a closed session was opened again"
    );
    assert_eq!(server.info().session_count(), 0);
    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn supersocket_server_can_greet_a_client_that_has_not_sent_anything() {
    let config = KcpConfig::default().handshake(KcpHandshake::SuperSocket);
    let listener = KcpListener::bind("127.0.0.1:0".parse().unwrap(), config.clone()).unwrap();
    let addr = listener.local_addr();
    let server = Server::builder(LineFilter::default)
        .listener(listener)
        .on_connected(async |session| {
            let _ = session.send("welcome\r\n").await;
        })
        .build()
        .unwrap();
    server.start().unwrap();

    let mut client = EasyClient::builder(LineFilter::default)
        .transport(KcpConnector::new(config))
        .connect(addr)
        .await
        .unwrap();

    receive(&mut client, "welcome").await;
    assert_eq!(server.info().session_count(), 1);
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, client.close()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_read_queue_still_reports_the_peer_timeout() {
    use supersocket::Listener;
    use tokio::io::AsyncReadExt;

    let config = KcpConfig::default().keep_alive(Duration::from_millis(40));
    let mut listener = KcpListener::bind("127.0.0.1:0".parse().unwrap(), config).unwrap();
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut data = Vec::new();
    for sn in 0..20u32 {
        let mut frame = [0u8; 25];
        frame[0] = 1;
        frame[4] = 81;
        frame[6] = 32;
        frame[12..16].copy_from_slice(&sn.to_le_bytes());
        frame[20] = 1;
        frame[24] = sn as u8;
        data.extend_from_slice(&frame);
    }
    peer.send_to(&data, listener.local_addr()).await.unwrap();
    let (mut stream, _) = timeout(WAIT, listener.accept())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;

    let mut received = Vec::new();
    let error = timeout(WAIT, stream.read_to_end(&mut received))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    assert_eq!(received, (0..20).collect::<Vec<u8>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_sessions_survive_connection_limits_and_draining() {
    use std::io;
    use supersocket::{BoxStream, ConnectionInfo, ListenAddr, Listener};
    use tokio::sync::mpsc;

    struct Observed(KcpListener, mpsc::Sender<()>);

    impl Listener for Observed {
        fn local_addr(&self) -> ListenAddr {
            Listener::local_addr(&self.0)
        }

        async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
            let result = self.0.accept().await?;
            self.1.try_send(()).unwrap();
            Ok(result)
        }
    }

    let config = KcpConfig::default().handshake(KcpHandshake::SuperSocket);
    let listener = KcpListener::bind("127.0.0.1:0".parse().unwrap(), config.clone()).unwrap();
    let addr = listener.local_addr();
    let (opened, mut events) = mpsc::channel(2);
    let server = Server::builder(LineFilter::default)
        .listener(Observed(listener, opened))
        .configure(|options| options.max_connections = Some(1))
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let clients =
        EasyClient::builder(LineFilter::default).transport(KcpConnector::new(config.clone()));
    let mut active = clients.connect(addr).await.unwrap();
    assert_eq!(timeout(WAIT, events.recv()).await.unwrap(), Some(()));
    let waiting = clients.connect(addr).await.unwrap();
    assert_eq!(timeout(WAIT, events.recv()).await.unwrap(), Some(()));

    active.send("before\r\n").await.unwrap();
    receive(&mut active, "before").await;
    server.stop_accepting();
    assert_eq!(timeout(WAIT, events.recv()).await.unwrap(), None);
    let error = EasyClient::builder(LineFilter::default)
        .transport(KcpConnector::new(
            config.handshake_timeout(Duration::from_millis(100)),
        ))
        .connect(addr)
        .await
        .unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    active.send("after\r\n").await.unwrap();
    receive(&mut active, "after").await;
    assert_eq!(server.info().session_count(), 1);
    timeout(WAIT, server.shutdown()).await.unwrap();
    assert_eq!(server.info().session_count(), 0);
    drop(waiting);
    drop(active);
    wait_for_port(addr).await;
}

async fn wait_for_port(addr: SocketAddr) {
    timeout(WAIT, async {
        loop {
            match UdpSocket::bind(addr).await {
                Ok(_) => return,
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
                    tokio::task::yield_now().await
                }
                Err(e) => panic!("rebinding {addr} failed: {e}"),
            }
        }
    })
    .await
    .expect("KCP task retained a closed socket");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_writer_is_bounded_and_releases_the_socket_at_close_timeout() {
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = EasyClient::builder(LineFilter::default)
        .transport(KcpConnector::new(
            KcpConfig::default().window_size(1, 1).mtu(100),
        ))
        .configure(|options| {
            options.send_buffer_limit = 1;
            options.close_timeout = Duration::from_millis(50);
        })
        .connect(peer.local_addr().unwrap())
        .await
        .unwrap();
    let local = client.local_addr().unwrap();
    client.send(vec![1; 32_768]).await.unwrap();
    let mut packet = [0; 128];
    timeout(WAIT, peer.recv_from(&mut packet))
        .await
        .unwrap()
        .unwrap();

    let err = client.sender().try_send(b"more").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
    timeout(Duration::from_secs(1), client.close())
        .await
        .unwrap();
    wait_for_port(local).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retransmits_in_both_directions_and_reassembles_out_of_order_data() {
    let config = KcpConfig::default().fast_mode().mtu(300);
    let (server, addr) = echo(config.clone());
    let relay = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = EasyClient::builder(LineFilter::default)
        .transport(KcpConnector::new(config))
        .connect(relay.local_addr().unwrap())
        .await
        .unwrap();
    let peer = client.local_addr().unwrap();
    let mut lost = [false; 2];
    let mut reordered = false;

    let forward = async {
        let mut datagram = [0; 512];
        let mut held: Option<Vec<u8>> = None;
        loop {
            let (len, source) = relay.recv_from(&mut datagram).await.unwrap();
            let data = &datagram[..len];
            let target = if source == addr {
                peer
            } else {
                addr
            };
            let side = usize::from(source == addr);
            if data[4] == 81 {
                if !lost[side] {
                    lost[side] = true;
                    continue;
                }
                if source == peer && len == 300 && !reordered {
                    if let Some(previous) = held.take() {
                        relay.send_to(data, target).await.unwrap();
                        relay.send_to(&previous, target).await.unwrap();
                        reordered = true;
                    } else {
                        held = Some(data.to_vec());
                        continue;
                    }
                }
            }
            // Also deliver a duplicate of the segment that overtook the held one.
            relay.send_to(data, target).await.unwrap();
        }
    };
    let exchange = async {
        client.send("start\r\n").await.unwrap();
        receive(&mut client, "start").await;
        let line = "0123456789abcdef".repeat(256);
        client.send(format!("{line}\r\nend\r\n")).await.unwrap();
        receive(&mut client, &line).await;
        receive(&mut client, "end").await;
        server.shutdown().await;
    };
    tokio::select! {
        () = forward => unreachable!(),
        result = timeout(WAIT, exchange) => result.unwrap(),
    }

    assert_eq!(lost, [true, true]);
    assert!(reordered);
}

#[tokio::test]
async fn standard_zero_conversation_negotiates_all_packed_segments() {
    use supersocket::Listener;
    use tokio::io::AsyncReadExt;

    let config = KcpConfig::default().stream_mode(false);
    let mut listener = KcpListener::bind("127.0.0.1:0".parse().unwrap(), config).unwrap();
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    peer.connect(listener.local_addr()).await.unwrap();

    let mut data = [0; 50];
    for (sn, segment) in data.chunks_exact_mut(25).enumerate() {
        segment[4] = 81;
        segment[6] = 32;
        segment[12] = sn as u8;
        segment[20] = 1;
        segment[24] = b'a' + sn as u8;
    }
    let mut mixed = data;
    mixed[25] = 1;
    peer.send(&mixed).await.unwrap();
    assert!(
        timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );

    peer.send(&data).await.unwrap();
    let (mut stream, _) = timeout(WAIT, listener.accept())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut buf = [0; 2];
    timeout(WAIT, stream.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&buf, b"ab");
    let mut ack = [0; 48];
    let n = timeout(WAIT, peer.recv(&mut ack)).await.unwrap().unwrap();
    assert_eq!(n, 48);
    assert_eq!(ack[4], 82);
    assert_ne!(ack[..4], [0; 4]);
    assert_eq!(ack[..4], ack[24..28]);
}
