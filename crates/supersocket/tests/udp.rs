//! Tests of the UDP listener.

mod common;

use std::{io, net::SocketAddr, time::Duration};

use common::{WAIT, next_reason, track_close_reasons};
use supersocket::{
    BoxStream, ConnectionInfo, ListenAddr, Listener, ServerBuilder,
    bytes::BytesMut,
    prelude::*,
    udp::{RouteResolver, SessionKey, UdpListener},
};
use tokio::{net::UdpSocket, sync::mpsc, time::timeout};

/// Echoes every line together with the address of the session.
fn echo() -> ServerBuilder<TextPackage> {
    Server::builder(LineFilter::default).on_package(async |session, package| {
        let reply = format!("{} from {}\r\n", package.text, session.remote_addr());
        session.send(reply).await?;
        Ok(())
    })
}

async fn receive(client: &UdpSocket) -> String {
    let mut buf = [0u8; 1024];
    let (length, _) = timeout(WAIT, client.recv_from(&mut buf))
        .await
        .expect("no reply")
        .unwrap();
    String::from_utf8_lossy(&buf[..length])
        .trim_end_matches("\r\n")
        .to_owned()
}

async fn exchange(client: &UdpSocket, server: SocketAddr, text: &str) -> String {
    client.send_to(text.as_bytes(), server).await.unwrap();
    receive(client).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn datagrams_become_sessions_keyed_by_their_sender() {
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = listener.local_addr();
    let server = echo().listener(listener).build().unwrap();
    assert_eq!(
        server.start().unwrap(),
        [ListenAddr::Other(format!("udp://{address}"))]
    );

    let alice = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let bob = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (alice_addr, bob_addr) = (alice.local_addr().unwrap(), bob.local_addr().unwrap());
    assert_eq!(
        exchange(&alice, address, "hello\r\n").await,
        format!("hello from {alice_addr}")
    );
    assert_eq!(
        exchange(&bob, address, "hi\r\n").await,
        format!("hi from {bob_addr}")
    );
    assert_eq!(
        exchange(&alice, address, "again\r\n").await,
        format!("again from {alice_addr}")
    );
    assert_eq!(server.info().session_count(), 2);

    // A package split across datagrams is joined, as it would be on a connection.
    alice.send_to(b"spl", address).await.unwrap();
    assert_eq!(
        exchange(&alice, address, "it\r\n").await,
        format!("split from {alice_addr}")
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_udp_sessions_are_closed_and_reopened() {
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = listener.local_addr();
    let (builder, mut reasons) = track_close_reasons(echo().configure(|options| {
        options.idle_session_timeout = Some(Duration::from_millis(100));
        options.clear_idle_session_interval = Duration::from_millis(50);
    }));
    let server = builder.listener(listener).build().unwrap();
    server.start().unwrap();

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    assert!(
        exchange(&client, address, "one\r\n")
            .await
            .starts_with("one from")
    );
    assert_eq!(next_reason(&mut reasons).await, CloseReason::Timeout);
    // The next datagram from the same peer opens a new session.
    assert!(
        exchange(&client, address, "two\r\n")
            .await
            .starts_with("two from")
    );
    assert_eq!(server.info().session_count(), 1);
    server.shutdown().await;
}

/// Keys sessions by the first byte of each datagram, whatever address it comes from.
struct ByFirstByte;

impl SessionKey for ByFirstByte {
    type Key = u8;

    fn key(&self, _remote: SocketAddr, datagram: &[u8]) -> u8 {
        datagram.first().copied().unwrap_or(0)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_can_be_keyed_by_the_datagram() {
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .keyed_by(ByFirstByte);
    let address = listener.local_addr();
    let server = echo().listener(listener).build().unwrap();
    server.start().unwrap();

    let first = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let second = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let first_addr = first.local_addr().unwrap();
    assert_eq!(
        exchange(&first, address, "a1\r\n").await,
        format!("a1 from {first_addr}")
    );
    // The second socket's datagram belongs to the same session: the peer moved, so the reply
    // goes to the second socket, while the session keeps the address it was opened from.
    assert_eq!(
        exchange(&second, address, "a2\r\n").await,
        format!("a2 from {first_addr}")
    );
    assert_eq!(server.info().session_count(), 1);
    assert_eq!(
        exchange(&first, address, "a3\r\n").await,
        format!("a3 from {first_addr}")
    );
    // A different first byte is another session.
    assert_eq!(
        exchange(&second, address, "b1\r\n").await,
        format!("b1 from {}", second.local_addr().unwrap())
    );
    assert_eq!(server.info().session_count(), 2);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_datagrams_are_ignored_and_big_batches_are_split() {
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = listener.local_addr();
    let (builder, mut reasons) = track_close_reasons(
        Server::builder(LineFilter::default).on_package(async |session, package| {
            if package.text == "big" {
                // Several datagrams' worth in one reply.
                session.send(format!("{}\r\n", "x".repeat(70_000))).await?;
            } else {
                session.send(format!("{}\r\n", package.text)).await?;
            }
            Ok(())
        }),
    );
    let server = builder.listener(listener).build().unwrap();
    server.start().unwrap();

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    // An empty datagram from an unknown peer opens nothing.
    client.send_to(b"", address).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(server.info().session_count(), 0);
    assert_eq!(exchange(&client, address, "one\r\n").await, "one");
    // An empty datagram is not the end of the stream either.
    client.send_to(b"", address).await.unwrap();
    assert_eq!(exchange(&client, address, "two\r\n").await, "two");
    assert!(reasons.try_recv().is_err(), "the session was closed");

    client.send_to(b"big\r\n", address).await.unwrap();
    let mut received = Vec::new();
    let mut buf = vec![0u8; 65_536];
    while received.len() < 70_002 {
        let (length, _) = timeout(WAIT, client.recv_from(&mut buf))
            .await
            .expect("the reply did not arrive")
            .unwrap();
        received.extend_from_slice(&buf[..length]);
    }
    assert_eq!(received.len(), 70_002);
    assert!(received[..70_000].iter().all(|&byte| byte == b'x'));
    assert_eq!(server.info().session_count(), 1);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_go_on_while_the_server_waits_for_a_connection_slot() {
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = listener.local_addr();
    let server = echo()
        .configure(|options| options.max_connections = Some(1))
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    let first = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let second = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let first_addr = first.local_addr().unwrap();
    assert_eq!(
        exchange(&first, address, "one\r\n").await,
        format!("one from {first_addr}")
    );
    // The second peer has to wait for a slot; the first one is still served meanwhile.
    second.send_to(b"waiting\r\n", address).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        exchange(&first, address, "two\r\n").await,
        format!("two from {first_addr}")
    );
    assert_eq!(server.info().session_count(), 1);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_accepting_keeps_serving_existing_udp_sessions_until_shutdown() {
    // Fields drop in declaration order. The signal closes only after the listener is gone.
    struct Observed {
        listener: UdpListener,
        _dropped: mpsc::Receiver<()>,
    }

    impl Listener for Observed {
        fn local_addr(&self) -> ListenAddr {
            Listener::local_addr(&self.listener)
        }

        async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
            self.listener.accept().await
        }
    }

    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = listener.local_addr();
    let (closed, signal) = mpsc::channel(1);
    let server = echo()
        .listener(Observed {
            listener,
            _dropped: signal,
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let active = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let other = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer = active.local_addr().unwrap();
    assert_eq!(
        exchange(&active, address, "first\r\n").await,
        format!("first from {peer}")
    );

    server.stop_accepting();
    timeout(WAIT, closed.closed()).await.unwrap();
    other.send_to(b"ignored\r\n", address).await.unwrap();

    assert_eq!(
        exchange(&active, address, "last\r\n").await,
        format!("last from {peer}")
    );
    assert_eq!(server.info().session_count(), 1);
    timeout(WAIT, server.shutdown()).await.unwrap();
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn udp_factory_binds_on_start_and_can_retry() {
    use supersocket::udp::UdpListenerFactory;

    let busy = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = busy.local_addr().unwrap();
    let server = echo()
        .listen_udp(addr)
        .listener_factory(UdpListenerFactory::new("127.0.0.1:0"))
        .build()
        .unwrap();

    assert!(server.start().is_err());
    drop(busy);
    let addresses = server.start().unwrap();

    assert_eq!(addresses[0], ListenAddr::Other(format!("udp://{addr}")));
    assert_ne!(addresses[1], ListenAddr::Other("udp://127.0.0.1:0".into()));
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    assert_eq!(
        exchange(&peer, addr, "factory\r\n").await,
        format!("factory from {}", peer.local_addr().unwrap())
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_udp_listener_preserves_routing_metadata_through_both_factories() {
    use supersocket::ConnectionParts;

    let (keys, mut observed) = mpsc::unbounded_channel();
    let filters = keys.clone();
    let server = Server::builder_with_context(move |context| {
        filters
            .send((
                "filter",
                context.connection().transport_key::<u8>().copied(),
            ))
            .unwrap();
        LineFilter::default()
    })
    .listener_factory(|| {
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        Ok(UdpListener::bind(address)?
            .keyed_by(ByFirstByte)
            .expose_key())
    })
    .connection_factory(move |stream: BoxStream, info: &ConnectionInfo| {
        keys.send(("connection", info.transport_key::<u8>().copied()))
            .unwrap();
        std::future::ready(Ok(ConnectionParts::from_stream(stream)))
    })
    .on_package(async |session, package| {
        session.send(format!("{}\r\n", package.text)).await?;
        Ok(())
    })
    .build()
    .unwrap();
    let address = server.start().unwrap()[0].to_string();
    let address = address.strip_prefix("udp://").unwrap().parse().unwrap();
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();

    assert_eq!(exchange(&peer, address, "abc\r\n").await, "abc");
    assert_eq!(observed.try_recv(), Ok(("connection", Some(b'a'))));
    assert_eq!(observed.try_recv(), Ok(("filter", Some(b'a'))));
    server.shutdown().await;
}

struct BracketEncoder;

impl PackageEncoder<[u8]> for BracketEncoder {
    fn encode(&self, package: &[u8], buf: &mut BytesMut) -> Result<(), ProtocolError> {
        buf.extend_from_slice(b"[");
        buf.extend_from_slice(package);
        buf.extend_from_slice(b"]");
        Ok(())
    }
}

async fn receive_datagram(client: &UdpSocket) -> Vec<u8> {
    let mut buf = [0u8; 256];
    let (length, _) = timeout(WAIT, client.recv_from(&mut buf))
        .await
        .expect("expected a UDP datagram")
        .unwrap();
    buf[..length].to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preserve_datagram_boundaries_sends_one_datagram_per_write_and_rejects_oversize() {
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .max_send_size(16)
        .preserve_datagram_boundaries(true)
        .keyed_by(ByFirstByte);
    let address = listener.local_addr();
    let (failures, mut rejected) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .on_package(move |session, package| {
            let failures = failures.clone();
            async move {
                match package.text.as_str() {
                    "aburst" => {
                        session.send(b"one").await?;
                        session.send(b"two").await?;
                        session.try_send(b"t1")?;
                        session.try_send(b"t2")?;
                    }
                    "avectored" => {
                        session.send_vectored(&[b"vec", b"-", b"ok"]).await?;
                        session.try_send_vectored(&[b"tv", b"-", b"ok"])?;
                    }
                    "aencoded" => {
                        session.send_package(&BracketEncoder, &b"enc"[..]).await?;
                        session.send(b"after").await?;
                    }
                    "alimit" => {
                        session.send([b'z'; 16]).await?;
                    }
                    "aoversize" => {
                        let send_err = session.send([b'x'; 17]).await.unwrap_err().kind();
                        let vec_err = session
                            .send_vectored(&[&[b'x'; 10], &[b'y'; 7]])
                            .await
                            .unwrap_err()
                            .kind();
                        let pkg_err = session
                            .send_package(&BracketEncoder, &[b'x'; 15][..])
                            .await
                            .unwrap_err()
                            .downcast::<io::Error>()
                            .expect("expected io::Error")
                            .kind();
                        let try_err = session.try_send([b'x'; 17]).unwrap_err().kind();
                        let last_err = session.send_last([b'x'; 17]).unwrap_err().kind();
                        failures
                            .send([send_err, vec_err, pkg_err, try_err, last_err])
                            .unwrap();
                        session.send(b"still-open").await?;
                    }
                    "alast" => {
                        session.try_send(b"penultimate")?;
                        session.send_last(b"bye")?;
                        let after_last = session.send(b"late").await.unwrap_err().kind();
                        assert_eq!(after_last, io::ErrorKind::BrokenPipe);
                    }
                    other => panic!("unexpected command: {other}"),
                }

                Ok(())
            }
        })
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();

    peer.send_to(b"aburst\r\n", address).await.unwrap();
    assert_eq!(receive_datagram(&peer).await, b"one");
    assert_eq!(receive_datagram(&peer).await, b"two");
    assert_eq!(receive_datagram(&peer).await, b"t1");
    assert_eq!(receive_datagram(&peer).await, b"t2");

    peer.send_to(b"avectored\r\n", address).await.unwrap();
    assert_eq!(receive_datagram(&peer).await, b"vec-ok");
    assert_eq!(receive_datagram(&peer).await, b"tv-ok");

    peer.send_to(b"aencoded\r\n", address).await.unwrap();
    assert_eq!(receive_datagram(&peer).await, b"[enc]");
    assert_eq!(receive_datagram(&peer).await, b"after");

    peer.send_to(b"alimit\r\n", address).await.unwrap();
    assert_eq!(receive_datagram(&peer).await, vec![b'z'; 16]);

    peer.send_to(b"aoversize\r\n", address).await.unwrap();
    assert_eq!(receive_datagram(&peer).await, b"still-open");
    assert_eq!(
        timeout(WAIT, rejected.recv()).await.unwrap().unwrap(),
        [io::ErrorKind::InvalidInput; 5]
    );

    peer.send_to(b"alast\r\n", address).await.unwrap();
    assert_eq!(receive_datagram(&peer).await, b"penultimate");
    assert_eq!(receive_datagram(&peer).await, b"bye");

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preserve_datagram_boundaries_disabled_retains_default_chunking() {
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .max_send_size(16)
        .preserve_datagram_boundaries(true)
        .preserve_datagram_boundaries(false);
    let address = listener.local_addr();
    let server = Server::builder(LineFilter::default)
        .on_package(async |session, _| {
            session.send([b'c'; 40]).await?;
            Ok(())
        })
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    peer.send_to(b"chunk\r\n", address).await.unwrap();

    let mut chunks = Vec::new();
    let mut total = 0;
    while total < 40 {
        let datagram = receive_datagram(&peer).await;
        assert!(datagram.len() <= 16);
        total += datagram.len();
        chunks.push(datagram);
    }

    assert_eq!(total, 40);
    assert!(chunks.len() >= 3);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_route_resolver_selects_dismisses_and_redirects_two_peers_to_one_session() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct Directory {
        lookups: AtomicUsize,
    }

    impl RouteResolver<u8> for Directory {
        async fn resolve(
            &self,
            _remote: SocketAddr,
            key: u8,
            datagram: supersocket::bytes::Bytes,
        ) -> Option<u8> {
            self.lookups.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await;
            if datagram.starts_with(b"drop") {
                return None;
            }

            match key {
                b'1' | b'2' => Some(b'A'),
                b'x' => None,
                other => Some(other),
            }
        }
    }

    let directory = Arc::new(Directory {
        lookups: AtomicUsize::new(0),
    });
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .keyed_by(ByFirstByte)
        .route_resolver(directory.clone());
    let address = listener.local_addr();
    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .on_package(move |session, package| {
            let seen_tx = seen_tx.clone();
            async move {
                seen_tx.send(session.id()).unwrap();
                session.send(format!("{}\r\n", package.text)).await?;
                Ok(())
            }
        })
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    let peer_one = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer_two = UdpSocket::bind("127.0.0.1:0").await.unwrap();

    // Dismissed by key and by datagram content before opening any session.
    peer_one.send_to(b"x-ignored\r\n", address).await.unwrap();
    peer_two.send_to(b"drop-me\r\n", address).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(server.info().session_count(), 0);

    // Two distinct peers and candidate keys redirect to the same logical session key.
    assert_eq!(exchange(&peer_one, address, "1first\r\n").await, "1first");
    assert_eq!(exchange(&peer_two, address, "2second\r\n").await, "2second");
    assert_eq!(exchange(&peer_one, address, "1third\r\n").await, "1third");
    assert_eq!(server.info().session_count(), 1);

    let first_id = seen_rx.try_recv().unwrap();
    assert_eq!(seen_rx.try_recv(), Ok(first_id));
    assert_eq!(seen_rx.try_recv(), Ok(first_id));
    assert_eq!(directory.lookups.load(Ordering::Relaxed), 5);

    // Selecting a distinct canonical key opens a second session.
    assert_eq!(exchange(&peer_two, address, "Bother\r\n").await, "Bother");
    assert_eq!(server.info().session_count(), 2);
    assert_ne!(seen_rx.try_recv().unwrap(), first_id);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_route_resolver_merges_two_peers_on_default_address_keying() {
    let canonical: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .route_resolver(move |_remote, _key, _datagram| async move {
            tokio::task::yield_now().await;
            Some(canonical)
        });
    let address = listener.local_addr();
    let server = echo().listener(listener).build().unwrap();
    server.start().unwrap();

    let peer_a = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer_b = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let first_addr = peer_a.local_addr().unwrap();

    assert_eq!(
        exchange(&peer_a, address, "from-a\r\n").await,
        format!("from-a from {first_addr}")
    );
    assert_eq!(
        exchange(&peer_b, address, "from-b\r\n").await,
        format!("from-b from {first_addr}")
    );
    assert_eq!(server.info().session_count(), 1);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_route_resolver_times_out_isolates_panics_and_cancels_on_shutdown() {
    struct OnDrop(mpsc::UnboundedSender<&'static str>, &'static str);

    impl Drop for OnDrop {
        fn drop(&mut self) {
            let _ = self.0.send(self.1);
        }
    }

    let (events_tx, mut events_rx) = mpsc::unbounded_channel();
    let timeout_listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .route_resolve_timeout(Duration::from_millis(50))
        .route_resolver({
            let events_tx = events_tx.clone();
            move |_remote, key, datagram: supersocket::bytes::Bytes| {
                if datagram.starts_with(b"sync-panic") {
                    panic!("synchronous resolver panic");
                }

                let events_tx = events_tx.clone();
                async move {
                    if datagram.starts_with(b"async-panic") {
                        tokio::task::yield_now().await;
                        panic!("asynchronous resolver panic");
                    }

                    if datagram.starts_with(b"slow") {
                        let _guard = OnDrop(events_tx.clone(), "timed-out-dropped");
                        let _ = events_tx.send("slow-entered");
                        std::future::pending::<()>().await;
                    }

                    Some(key)
                }
            }
        });
    let timeout_addr = timeout_listener.local_addr();
    let server = echo().listener(timeout_listener).build().unwrap();
    server.start().unwrap();

    let slow_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let fast_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let fast_addr = fast_peer.local_addr().unwrap();

    slow_peer.send_to(b"slow\r\n", timeout_addr).await.unwrap();
    assert_eq!(
        timeout(WAIT, events_rx.recv()).await.unwrap(),
        Some("slow-entered")
    );

    // A fast peer resolves and routes while the slow lookup is still suspended, proving no lock
    // or receive loop stall blocks concurrent routes.
    assert_eq!(
        exchange(&fast_peer, timeout_addr, "fast\r\n").await,
        format!("fast from {fast_addr}")
    );
    assert_eq!(
        timeout(WAIT, events_rx.recv()).await.unwrap(),
        Some("timed-out-dropped")
    );
    assert_eq!(server.info().session_count(), 1);

    // Both synchronous and asynchronous panics drop only the offending datagram.
    slow_peer
        .send_to(b"sync-panic\r\n", timeout_addr)
        .await
        .unwrap();
    slow_peer
        .send_to(b"async-panic\r\n", timeout_addr)
        .await
        .unwrap();
    assert_eq!(
        exchange(&fast_peer, timeout_addr, "still-alive\r\n").await,
        format!("still-alive from {fast_addr}")
    );
    server.shutdown().await;

    // Pending lookups with a long timeout are cancelled immediately when the server shuts down,
    // even when an active session also holds the receiver.
    let (shutdown_tx, mut shutdown_rx) = mpsc::unbounded_channel();
    let shutdown_listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .route_resolve_timeout(Duration::from_secs(60))
        .route_resolver(move |_remote, key, datagram: supersocket::bytes::Bytes| {
            let shutdown_tx = shutdown_tx.clone();
            async move {
                if datagram.starts_with(b"hang") {
                    let _guard = OnDrop(shutdown_tx.clone(), "shutdown-cancelled");
                    let _ = shutdown_tx.send("hang-entered");
                    std::future::pending::<()>().await;
                }

                Some(key)
            }
        });
    let shutdown_addr = shutdown_listener.local_addr();
    let shutdown_server = echo().listener(shutdown_listener).build().unwrap();
    shutdown_server.start().unwrap();

    assert_eq!(
        exchange(&fast_peer, shutdown_addr, "active\r\n").await,
        format!("active from {fast_addr}")
    );
    slow_peer.send_to(b"hang\r\n", shutdown_addr).await.unwrap();
    assert_eq!(
        timeout(WAIT, shutdown_rx.recv()).await.unwrap(),
        Some("hang-entered")
    );

    timeout(Duration::from_secs(2), shutdown_server.shutdown())
        .await
        .expect("shutdown waited for the route resolve timeout");
    assert_eq!(
        timeout(Duration::from_secs(2), shutdown_rx.recv())
            .await
            .expect("in-flight route resolution was not cancelled on shutdown"),
        Some("shutdown-cancelled")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_initial_route_resolutions_for_one_canonical_key_open_one_session() {
    use std::sync::Arc;
    use tokio::sync::Barrier;

    let barrier = Arc::new(Barrier::new(2));
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .keyed_by(ByFirstByte)
        .route_resolver(move |_remote, _key, _datagram| {
            let barrier = barrier.clone();
            async move {
                barrier.wait().await;
                Some(b'M')
            }
        });
    let address = listener.local_addr();
    let (packages_tx, mut packages_rx) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .on_package(move |session, package| {
            let packages_tx = packages_tx.clone();
            async move {
                packages_tx.send((session.id(), package.text)).unwrap();
                Ok(())
            }
        })
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    let peer_a = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer_b = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    peer_a.send_to(b"1alpha\r\n", address).await.unwrap();
    peer_b.send_to(b"2beta\r\n", address).await.unwrap();

    let (first_id, first_text) = timeout(WAIT, packages_rx.recv()).await.unwrap().unwrap();
    let (second_id, second_text) = timeout(WAIT, packages_rx.recv()).await.unwrap().unwrap();

    assert_eq!(first_id, second_id);
    let mut texts = [first_text, second_text];
    texts.sort();
    assert_eq!(texts, ["1alpha", "2beta"]);
    assert_eq!(server.info().session_count(), 1);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_route_resolver_preserves_per_peer_receive_order_for_stream_framing() {
    use std::sync::Arc;
    use tokio::sync::Semaphore;

    let first_gate = Arc::new(Semaphore::new(0));
    let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .route_resolver({
            let first_gate = first_gate.clone();
            move |_remote, key, datagram: supersocket::bytes::Bytes| {
                let first_gate = first_gate.clone();
                let entered_tx = entered_tx.clone();
                async move {
                    if datagram.as_ref() == b"hel" {
                        entered_tx.send(()).unwrap();
                        first_gate.acquire().await.unwrap().forget();
                    }

                    Some(key)
                }
            }
        });
    let address = listener.local_addr();
    let server = Server::builder(LineFilter::default)
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    let framed_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let probe_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();

    framed_peer.send_to(b"hel", address).await.unwrap();
    timeout(WAIT, entered_rx.recv()).await.unwrap().unwrap();
    framed_peer.send_to(b"lo\r\n", address).await.unwrap();

    // The shared socket is drained past `lo\r\n` once a later datagram from another peer echoes.
    assert_eq!(exchange(&probe_peer, address, "probe\r\n").await, "probe");

    first_gate.add_permits(1);
    assert_eq!(receive(&framed_peer).await, "hello");
    assert_eq!(exchange(&framed_peer, address, "after\r\n").await, "after");

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_route_resolver_isolates_one_peers_backlog_from_other_peers_lookup_slots() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::sync::Semaphore;

    let slow_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let slow_addr = slow_peer.local_addr().unwrap();
    let fast_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();

    let slow_gate = Arc::new(Semaphore::new(0));
    let slow_active = Arc::new(AtomicUsize::new(0));
    let slow_peak = Arc::new(AtomicUsize::new(0));
    let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();

    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .route_resolve_concurrency(2)
        .queue_capacity(2)
        .route_resolver({
            let slow_gate = slow_gate.clone();
            let slow_active = slow_active.clone();
            let slow_peak = slow_peak.clone();
            move |remote, key, _datagram| {
                let slow_gate = slow_gate.clone();
                let slow_active = slow_active.clone();
                let slow_peak = slow_peak.clone();
                let entered_tx = entered_tx.clone();
                async move {
                    if remote == slow_addr {
                        let current = slow_active.fetch_add(1, Ordering::SeqCst) + 1;
                        slow_peak.fetch_max(current, Ordering::SeqCst);
                        let _ = entered_tx.send(());
                        slow_gate.acquire().await.unwrap().forget();
                        slow_active.fetch_sub(1, Ordering::SeqCst);
                    }

                    Some(key)
                }
            }
        });
    let address = listener.local_addr();
    let server = Server::builder(LineFilter::default)
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    for line in [b"s1\r\n", b"s2\r\n", b"s3\r\n", b"s4\r\n"] {
        slow_peer.send_to(line, address).await.unwrap();
    }
    timeout(WAIT, entered_rx.recv()).await.unwrap().unwrap();

    // Even with a 4-packet backlog from `slow_peer` under concurrency 2, `fast_peer` gets a slot.
    fast_peer.send_to(b"fast\r\n", address).await.unwrap();
    let mut buf = [0u8; 64];
    let (len, _) = timeout(Duration::from_millis(400), fast_peer.recv_from(&mut buf))
        .await
        .expect("one peer's backlog occupied all lookup slots")
        .unwrap();
    assert_eq!(&buf[..len], b"fast\r\n");
    assert_eq!(slow_peak.load(Ordering::SeqCst), 1);

    for expected in ["s1", "s2", "s3"] {
        slow_gate.add_permits(1);
        assert_eq!(receive(&slow_peer).await, expected);
    }
    assert_eq!(slow_peak.load(Ordering::SeqCst), 1);

    // `s4` exceeded the bounded per-source pending queue while `s1` was blocked.
    slow_gate.add_permits(1);
    assert_eq!(exchange(&slow_peer, address, "s5\r\n").await, "s5");

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_route_resolver_keeps_newest_reply_address_when_older_lookup_finishes_late() {
    use std::sync::Arc;
    use tokio::sync::Semaphore;

    let stale_gate = Arc::new(Semaphore::new(0));
    let migrated_gate = Arc::new(Semaphore::new(0));
    let (events_tx, mut events_rx) = mpsc::unbounded_channel();

    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .keyed_by(ByFirstByte)
        .route_resolver({
            let stale_gate = stale_gate.clone();
            let migrated_gate = migrated_gate.clone();
            move |_remote, key, datagram: supersocket::bytes::Bytes| {
                let stale_gate = stale_gate.clone();
                let migrated_gate = migrated_gate.clone();
                let events_tx = events_tx.clone();
                async move {
                    if datagram.starts_with(b"Kstale-open") {
                        events_tx.send("stale-entered").unwrap();
                        stale_gate.acquire().await.unwrap().forget();
                        return Some(key);
                    }

                    if datagram.starts_with(b"Kmigrated") {
                        events_tx.send("migrated-entered").unwrap();
                        migrated_gate.acquire().await.unwrap().forget();
                        return Some(key);
                    }

                    if datagram.starts_with(b"Kdismissed") {
                        events_tx.send("dismissed").unwrap();
                        return None;
                    }

                    Some(key)
                }
            }
        });
    let address = listener.local_addr();
    let server = Server::builder(LineFilter::default)
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    let stale_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let current_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let migrated_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let dismissed_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();

    stale_peer
        .send_to(b"Kstale-open\r\n", address)
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, events_rx.recv()).await.unwrap(),
        Some("stale-entered")
    );

    assert_eq!(
        exchange(&current_peer, address, "Kcurrent-open\r\n").await,
        "Kcurrent-open"
    );

    // Completing the older lookup delivers its package without reverting replies to `stale_peer`.
    stale_gate.add_permits(1);
    let (reply, recipient) = tokio::select! {
        reply = receive(&current_peer) => (reply, "current"),
        reply = receive(&stale_peer) => (reply, "stale"),
    };
    assert_eq!((recipient, reply.as_str()), ("current", "Kstale-open"));

    // A later dismissed datagram must not block an earlier valid migration from advancing replies.
    migrated_peer
        .send_to(b"Kmigrated\r\n", address)
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, events_rx.recv()).await.unwrap(),
        Some("migrated-entered")
    );
    dismissed_peer
        .send_to(b"Kdismissed\r\n", address)
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, events_rx.recv()).await.unwrap(),
        Some("dismissed")
    );

    migrated_gate.add_permits(1);
    let (reply, recipient) = tokio::select! {
        reply = receive(&migrated_peer) => (reply, "migrated"),
        reply = receive(&current_peer) => (reply, "current"),
        reply = receive(&dismissed_peer) => (reply, "dismissed"),
    };
    assert_eq!((recipient, reply.as_str()), ("migrated", "Kmigrated"));

    // A genuinely newer arrival from `stale_peer` can still move replies back to it.
    assert_eq!(
        exchange(&stale_peer, address, "Kreturned\r\n").await,
        "Kreturned"
    );
    assert_eq!(server.info().session_count(), 1);

    server.shutdown().await;
}
