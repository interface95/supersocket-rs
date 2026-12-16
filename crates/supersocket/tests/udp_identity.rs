//! Transport routing keys are metadata, distinct from authenticated application identities.

mod common;

use std::{cell::Cell, marker::PhantomData, net::SocketAddr};

use common::WAIT;
use supersocket::{
    Listener,
    prelude::*,
    udp::{SessionKey, UdpListener},
};
use tokio::{net::UdpSocket, sync::mpsc, time::timeout};

struct ByFirstByte;

impl SessionKey for ByFirstByte {
    type Key = u8;

    fn key(&self, _remote: SocketAddr, datagram: &[u8]) -> u8 {
        datagram[0]
    }
}

struct Route(u8);

impl SessionState for Route {}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn udp_session_factory_receives_the_key_without_authenticating_it() {
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .keyed_by(ByFirstByte)
        .expose_key();
    let address = listener.local_addr();
    let (sender, mut sessions) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .session_with(|connection| Route(*connection.transport_key::<u8>().unwrap()))
        .on_package(move |session, _| {
            sender.send(session).unwrap();
            std::future::ready(Ok(()))
        })
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    let first = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let moved = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    first.send_to(b"a1\r\n", address).await.unwrap();
    let a = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();
    moved.send_to(b"a2\r\n", address).await.unwrap();
    let a2 = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();
    moved.send_to(b"b1\r\n", address).await.unwrap();
    let b = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();

    assert_eq!(a, a2);
    assert_ne!(a, b);
    assert_eq!(a.state().0, b'a');
    assert_eq!(b.state().0, b'b');
    assert_eq!(a.connection_info().transport_key::<String>(), None);
    assert_eq!(server.info().sessions().get_by_key("a"), None);
    assert_eq!(server.info().session_count(), 2);
    server.shutdown().await;
}

#[tokio::test]
async fn rekeying_disables_exposure_and_still_accepts_send_only_keys() {
    struct LocalKey;

    impl SessionKey for LocalKey {
        type Key = (u8, PhantomData<Cell<()>>);

        fn key(&self, _remote: SocketAddr, datagram: &[u8]) -> Self::Key {
            (datagram[0], PhantomData)
        }
    }

    let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .expose_key()
        .keyed_by(LocalKey);
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    peer.send_to(b"a", listener.local_addr()).await.unwrap();

    let (_, connection) = timeout(WAIT, listener.accept())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(connection.transport_key::<SocketAddr>().is_none());
    assert!(
        connection
            .transport_key::<<LocalKey as SessionKey>::Key>()
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exposed_transport_key_reflects_canonical_key_from_async_route_resolver() {
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .keyed_by(ByFirstByte)
        .route_resolver(async |_remote, key, _datagram| {
            tokio::task::yield_now().await;
            match key {
                b'1' | b'2' => Some(b'Z'),
                other => Some(other),
            }
        })
        .expose_key();
    let address = listener.local_addr();
    let (sender, mut sessions) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .session_with(|connection| Route(*connection.transport_key::<u8>().unwrap()))
        .on_package(move |session, _| {
            sender.send(session).unwrap();
            std::future::ready(Ok(()))
        })
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    let peer_one = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let peer_two = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    peer_one.send_to(b"1one\r\n", address).await.unwrap();
    let first = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();
    peer_two.send_to(b"2two\r\n", address).await.unwrap();
    let second = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();

    assert_eq!(first, second);
    assert_eq!(first.state().0, b'Z');
    assert_eq!(first.connection_info().transport_key::<u8>(), Some(&b'Z'));
    assert_eq!(server.info().sessions().get_by_key("Z"), None);
    assert_eq!(server.info().session_count(), 1);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn out_of_order_canonical_merge_preserves_exposed_key_and_monotonic_reply_target() {
    use std::sync::Arc;
    use tokio::sync::Semaphore;

    let slow_gate = Arc::new(Semaphore::new(0));
    let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
    let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
        .unwrap()
        .keyed_by(ByFirstByte)
        .route_resolver({
            let slow_gate = slow_gate.clone();
            move |_remote, key, _datagram| {
                let slow_gate = slow_gate.clone();
                let entered_tx = entered_tx.clone();
                async move {
                    if key == b'1' {
                        entered_tx.send(()).unwrap();
                        slow_gate.acquire().await.unwrap().forget();
                    }

                    match key {
                        b'1' | b'2' => Some(b'Z'),
                        other => Some(other),
                    }
                }
            }
        })
        .expose_key();
    let address = listener.local_addr();
    let (sender, mut observed) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .session_with(|connection| Route(*connection.transport_key::<u8>().unwrap()))
        .on_package(move |session, package| {
            let sender = sender.clone();
            async move {
                sender
                    .send((session.clone(), package.text.clone()))
                    .unwrap();
                session.send(format!("{}\r\n", package.text)).await?;
                Ok(())
            }
        })
        .listener(listener)
        .build()
        .unwrap();
    server.start().unwrap();

    let stale_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let latest_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let latest_addr = latest_peer.local_addr().unwrap();

    stale_peer.send_to(b"1older\r\n", address).await.unwrap();
    timeout(WAIT, entered_rx.recv()).await.unwrap().unwrap();

    latest_peer.send_to(b"2newer\r\n", address).await.unwrap();
    let mut buf = [0u8; 64];
    let (len, _) = timeout(WAIT, latest_peer.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&buf[..len], b"2newer\r\n");

    slow_gate.add_permits(1);
    let mut stale_buf = [0u8; 64];
    let (recipient, got) = tokio::select! {
        res = latest_peer.recv_from(&mut buf) => ("latest", buf[..res.unwrap().0].to_vec()),
        res = stale_peer.recv_from(&mut stale_buf) => ("stale", stale_buf[..res.unwrap().0].to_vec()),
    };
    assert_eq!((recipient, got.as_slice()), ("latest", &b"1older\r\n"[..]));

    let (first_session, first_pkg) = timeout(WAIT, observed.recv()).await.unwrap().unwrap();
    let (second_session, second_pkg) = timeout(WAIT, observed.recv()).await.unwrap().unwrap();
    assert_eq!(first_session, second_session);
    assert_eq!(
        (first_pkg.as_str(), second_pkg.as_str()),
        ("2newer", "1older")
    );
    assert_eq!(first_session.state().0, b'Z');
    assert_eq!(first_session.remote_addr(), latest_addr);
    assert_eq!(server.info().session_count(), 1);

    server.shutdown().await;
}
