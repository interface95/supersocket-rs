//! Startup and rollback of custom listener factories.

use std::{
    io,
    net::{SocketAddr, UdpSocket},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use supersocket::{
    BoxStream, ConnectionInfo, Error, LineFilter, ListenAddr, Listener, Server, ServerStatus,
    server::ListenerFactory,
};
use tokio::{sync::oneshot, time::timeout};

struct BoundSocket(UdpSocket);

impl Listener for BoundSocket {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other(format!("test://{}", self.0.local_addr().unwrap()))
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        std::future::pending().await
    }
}

struct SocketFactory(SocketAddr);

impl ListenerFactory for SocketFactory {
    type Listener = BoundSocket;

    fn bind(&self) -> io::Result<Self::Listener> {
        UdpSocket::bind(self.0).map(BoundSocket)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_start_releases_factory_sockets_and_preserves_prebound_listeners_in_order() {
    let reserved = UdpSocket::bind("127.0.0.1:0").unwrap();
    let address = reserved.local_addr().unwrap();
    let prebound = BoundSocket(UdpSocket::bind("127.0.0.1:0").unwrap());
    let prebound_address = prebound.0.local_addr().unwrap();
    let fail = AtomicBool::new(true);
    let server = Server::builder(LineFilter::default)
        .listener_factory(SocketFactory(address))
        .listener(prebound)
        .listener_factory(move || {
            if fail.swap(false, Ordering::SeqCst) {
                return Err(io::ErrorKind::PermissionDenied.into());
            }

            UdpSocket::bind("127.0.0.1:0").map(BoundSocket)
        })
        .listen("127.0.0.1:0")
        .build()
        .unwrap();

    let error = server.start().unwrap_err();

    assert!(matches!(error, Error::Io(e) if e.kind() == io::ErrorKind::AddrInUse));
    assert_eq!(server.status(), ServerStatus::Idle);

    drop(reserved);
    let error = server.start().unwrap_err();

    assert!(matches!(error, Error::Io(e) if e.kind() == io::ErrorKind::PermissionDenied));
    assert_eq!(server.status(), ServerStatus::Idle);
    assert!(UdpSocket::bind(address).is_ok());
    assert!(UdpSocket::bind(prebound_address).is_err());

    let addresses = server.start().unwrap();

    assert_eq!(addresses.len(), 4);
    assert!(addresses[0].tcp().is_some());
    assert_eq!(addresses[1].to_string(), format!("test://{address}"));
    assert_eq!(
        addresses[2].to_string(),
        format!("test://{prebound_address}")
    );
    assert!(addresses[3].to_string().starts_with("test://"));
    assert!(matches!(server.start(), Err(Error::AlreadyStarted)));

    server.shutdown().await;

    assert!(UdpSocket::bind(address).is_ok());
    assert!(UdpSocket::bind(prebound_address).is_ok());
}

#[tokio::test]
async fn a_factory_panic_does_not_prevent_retry() {
    let fail = AtomicBool::new(true);
    let server = Server::builder(LineFilter::default)
        .listener_factory(move || {
            assert!(!fail.swap(false, Ordering::SeqCst), "bind panicked");
            UdpSocket::bind("127.0.0.1:0").map(BoundSocket)
        })
        .build()
        .unwrap();

    let error = server.start().unwrap_err();

    assert!(matches!(error, Error::Io(e) if e.to_string().contains("bind panicked")));
    assert_eq!(server.status(), ServerStatus::Idle);
    assert_eq!(server.start().unwrap().len(), 1);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_during_binding_drops_new_listeners_and_skips_remaining_factories() {
    let (entered, wait) = oneshot::channel();
    let entered = std::sync::Mutex::new(Some(entered));
    let (resume, paused) = std::sync::mpsc::channel();
    let paused = std::sync::Mutex::new(paused);
    let called = Arc::new(AtomicBool::new(false));
    let second = called.clone();
    let server = Server::builder(LineFilter::default)
        .listener_factory(move || {
            let socket = UdpSocket::bind("127.0.0.1:0")?;
            entered
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(socket.local_addr()?)
                .unwrap();
            paused
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            Ok(BoundSocket(socket))
        })
        .listener_factory(move || {
            second.store(true, Ordering::SeqCst);
            UdpSocket::bind("127.0.0.1:0").map(BoundSocket)
        })
        .build()
        .unwrap();
    let starting = server.clone();
    let start = tokio::task::spawn_blocking(move || starting.start());
    let address = timeout(Duration::from_secs(5), wait)
        .await
        .unwrap()
        .unwrap();

    let shutdown = server.shutdown();
    tokio::pin!(shutdown);
    assert!(futures_util::poll!(&mut shutdown).is_pending());
    resume.send(()).unwrap();
    shutdown.await;

    assert!(matches!(start.await.unwrap(), Err(Error::NotRunning)));
    assert!(!called.load(Ordering::SeqCst));
    assert_eq!(server.status(), ServerStatus::Stopped);
    assert!(UdpSocket::bind(address).is_ok());
}
