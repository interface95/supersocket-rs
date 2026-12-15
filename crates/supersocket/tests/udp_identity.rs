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
