//! Bound TCP and Unix sockets may pass to a replacement without closing the listening port.

use std::{
    borrow::Borrow,
    collections::HashMap,
    sync::{Arc, Weak},
};

use tokio_util::{
    sync::CancellationToken,
    task::{TaskTracker, task_tracker::TaskTrackerToken},
};

#[cfg(unix)]
use super::unix_socket_id;
use super::{Admission, Bound, ConnectionLimit, Endpoint};
use crate::{Error, ListenAddr, Server, SessionState};

// Only listener tasks keep the sockets alive. Retained management handles cannot delay release.
#[derive(Debug, Default)]
pub(crate) struct SharedListeners {
    sockets: HashMap<ListenAddr, (Weak<Bound>, Weak<Endpoint>)>,
    bindings: TaskTracker,
}

// Drop the socket before signalling release. A replacement sharing that socket owns a
// separate binding, so its lifetime cannot hold up retirement of the old listener.
struct Binding {
    bound: Arc<Bound>,
    _lease: TaskTrackerToken,
}

impl Borrow<Bound> for Binding {
    fn borrow(&self) -> &Bound {
        &self.bound
    }
}

impl SharedListeners {
    pub(crate) async fn released(&self) {
        self.bindings.close();
        self.bindings.wait().await;
    }

    pub(crate) fn extend(&mut self, previous: &Self) {
        for (address, (socket, endpoint)) in &previous.sockets {
            // A manually stopped instance may still be listed after another took its port.
            if socket.strong_count() != 0 {
                self.sockets
                    .insert(address.clone(), (socket.clone(), endpoint.clone()));
            }
        }
    }

    fn bind(&mut self, endpoint: &Endpoint) -> Result<Arc<Bound>, Error> {
        let address = endpoint.addr();

        // Each socket can pass to just one replacement, including when an instance is renamed.
        let previous = self
            .sockets
            .remove(&address)
            .and_then(|(bound, owner)| Some((bound.upgrade()?, owner.upgrade()?)));
        let Some((bound, owner)) = previous else {
            return endpoint.bind().map(Arc::new);
        };

        #[cfg(unix)]
        if let Bound::Unix { path, file_id, .. } = &*bound {
            if unix_socket_id(path).ok() != Some(*file_id) {
                return Err(Error::InvalidOptions(format!(
                    "socket path {address} has changed"
                )));
            }
        }

        let old = &owner.options;
        let new = &endpoint.options;
        if old.backlog != new.backlog
            || (matches!(&*bound, Bound::Tcp(_))
                && (old.reuse_port != new.reuse_port
                    || old.socket_send_buffer_size != new.socket_send_buffer_size
                    || old.socket_receive_buffer_size != new.socket_receive_buffer_size))
        {
            return Err(Error::InvalidOptions(format!(
                "changing backlog, reuse_port or socket buffer sizes requires rebinding {address}"
            )));
        }

        Ok(bound)
    }
}

impl<P: Send + 'static, S: SessionState> Server<P, S> {
    pub(crate) fn with_admission(mut self, admission: Arc<Admission>) -> Self {
        let server = Arc::get_mut(&mut self.inner).expect("newly built server");
        let info = Arc::get_mut(&mut server.info).expect("unpublished server information");
        info.live = Some(admission.options.clone());
        server.connection_limit = ConnectionLimit::Hosted(admission);
        self
    }

    pub(crate) fn retire(&self) {
        // Serialize with serve_connection so it cannot register after wait_drained returns.
        // Listener tasks already own tracker tokens until they finish spawning connections.
        {
            let _lifecycle = self.inner.info.lifecycle.lock().unwrap();
            self.inner.tracker.close();
        }

        self.inner.info.accepting.cancel();
    }

    pub(crate) async fn wait_drained(&self) {
        self.inner.tracker.wait().await;
    }

    pub(crate) async fn start_hosted(
        &self,
        available: &mut SharedListeners,
        activate: &CancellationToken,
    ) -> Result<(Vec<ListenAddr>, SharedListeners), Error> {
        let mut listeners = SharedListeners::default();
        let addresses = self.start_with(
            |endpoint| {
                let bound = available.bind(endpoint)?;
                listeners.sockets.insert(
                    bound.local_addr()?,
                    (Arc::downgrade(&bound), Arc::downgrade(endpoint)),
                );
                Ok(Binding {
                    bound,
                    _lease: listeners.bindings.token(),
                })
            },
            Some(activate),
        )?;
        self.wait_for_startup().await?;
        Ok((addresses, listeners))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use supersocket_proto::{LineFilter, TextPackage};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, duplex},
        net::TcpStream,
        sync::{Notify, mpsc},
        time::timeout,
    };

    use super::*;
    use crate::{CloseReason, ConnectionInfo, ServerStatus};

    const WAIT: Duration = Duration::from_secs(5);

    fn tcp(address: impl ToString, greeting: u8) -> Server<TextPackage> {
        Server::builder(LineFilter::default)
            .listen(address)
            .on_connected(move |session| async move { session.send([greeting]).await.unwrap() })
            .build()
            .unwrap()
    }

    async fn greeting(address: std::net::SocketAddr) -> u8 {
        let mut client = TcpStream::connect(address).await.unwrap();
        timeout(WAIT, client.read_u8()).await.unwrap().unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn retirement_drains_handshakes_idle_sessions_and_close_callbacks() {
        let finish = Arc::new(Notify::new());
        let resume = finish.clone();
        let (closed, mut reasons) = mpsc::unbounded_channel();
        let mut options = crate::ServerOptions {
            max_package_length: 8,
            idle_session_timeout: Some(Duration::from_millis(40)),
            clear_idle_session_interval: Duration::from_millis(10),
            ..crate::ServerOptions::default()
        };
        let admission = Arc::new(Admission::new(&options));
        let old = Server::builder(LineFilter::default)
            .options(options.clone())
            .require_handshake()
            .on_package(async |session, package| {
                if package.text == "begin" {
                    session.send(b"?").await?;
                    return Ok(());
                }

                session.complete_handshake();
                Ok(())
            })
            .on_connected(async |session| session.send(b"ok").await.unwrap())
            .on_closed(move |_, reason| {
                closed.send(reason).unwrap();
                let resume = resume.clone();
                async move { resume.notified().await }
            })
            .build()
            .unwrap()
            .with_admission(admission.clone());
        old.start().unwrap();
        old.stop_accepting();
        let (mut peer, stream) = duplex(32);
        old.serve_connection(stream, ConnectionInfo::default())
            .unwrap();
        peer.write_all(b"begin\r\n").await.unwrap();
        assert_eq!(timeout(WAIT, peer.read_u8()).await.unwrap().unwrap(), b'?');
        assert_eq!(old.info().session_count(), 0);

        options.max_package_length = 32;
        admission.publish(&options);
        old.retire();

        assert_eq!(old.status(), ServerStatus::Draining);
        assert!(matches!(
            old.serve_connection(duplex(32).0, ConnectionInfo::default()),
            Err(Error::NotRunning)
        ));
        tokio::select! {
            biased;
            () = old.wait_drained() => panic!("handshake still pending"),
            result = peer.write_all(b"larger handshake\r\n") => result.unwrap(),
        }

        let mut reply = [0; 2];
        timeout(WAIT, peer.read_exact(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&reply, b"ok");
        assert_eq!(
            timeout(WAIT, reasons.recv()).await.unwrap(),
            Some(CloseReason::Timeout)
        );
        assert_eq!(old.info().session_count(), 0);
        tokio::select! {
            biased;
            () = old.wait_drained() => panic!("close callback still running"),
            () = std::future::ready(()) => {}
        }

        finish.notify_one();
        timeout(WAIT, old.wait_drained()).await.unwrap();
        timeout(WAIT, old.shutdown()).await.unwrap();
        assert_eq!(old.status(), ServerStatus::Stopped);
    }

    #[tokio::test]
    async fn a_scan_cannot_close_idle_clients_after_the_timeout_was_disabled() {
        use std::sync::Mutex;

        use crate::{ServerOptions, Session, SessionStore};

        struct Store {
            session: Mutex<Option<Session>>,
            admission: Arc<Admission>,
            scanned: Arc<Notify>,
        }

        impl SessionStore for Store {
            fn insert(&self, session: Session) -> bool {
                *self.session.lock().unwrap() = Some(session);
                true
            }

            fn remove(&self, _: &Session) {
                self.session.lock().unwrap().take();
            }

            fn get(&self, id: u64) -> Option<Session> {
                self.session
                    .lock()
                    .unwrap()
                    .clone()
                    .filter(|s| s.id() == id)
            }

            fn for_each(&self, visit: &mut dyn FnMut(&Session)) {
                if let Some(session) = self.session.lock().unwrap().as_ref() {
                    visit(session);

                    // Model a commit between collecting a candidate and closing it.
                    self.admission.publish(&ServerOptions::default());
                    self.scanned.notify_one();
                }
            }
        }

        let options = ServerOptions {
            idle_session_timeout: Some(Duration::from_millis(1)),
            clear_idle_session_interval: Duration::from_millis(20),
            ..ServerOptions::default()
        };
        let admission = Arc::new(Admission::new(&options));
        let scanned = Arc::new(Notify::new());
        let server = Server::builder(LineFilter::default)
            .options(options)
            .session_store(Store {
                session: Mutex::new(None),
                admission: admission.clone(),
                scanned: scanned.clone(),
            })
            .on_package(async |s, _| {
                s.send(b"ok").await?;
                Ok(())
            })
            .build()
            .unwrap()
            .with_admission(admission);
        server.start().unwrap();
        let (mut peer, stream) = duplex(32);
        server
            .serve_connection(stream, ConnectionInfo::default())
            .unwrap();
        timeout(WAIT, scanned.notified()).await.unwrap();

        peer.write_all(b"hello\r\n").await.unwrap();
        let mut reply = [0; 2];
        timeout(WAIT, peer.read_exact(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&reply, b"ok");
        server.shutdown().await;
    }

    #[tokio::test]
    async fn retirement_preserves_an_accepted_stream_waiting_for_a_slot() {
        use supersocket_connection::BoxStream;

        struct Incoming(mpsc::Receiver<BoxStream>);

        impl crate::Listener for Incoming {
            fn local_addr(&self) -> ListenAddr {
                ListenAddr::Other("memory".into())
            }

            async fn accept(&mut self) -> std::io::Result<Option<(BoxStream, ConnectionInfo)>> {
                Ok(self
                    .0
                    .recv()
                    .await
                    .map(|stream| (stream, ConnectionInfo::default())))
            }
        }

        for raise_limit in [false, true] {
            let (tx, rx) = mpsc::channel(1);
            let mut options = crate::ServerOptions {
                max_connections: Some(1),
                ..crate::ServerOptions::default()
            };
            let admission = Arc::new(Admission::new(&options));
            let old = Server::builder(LineFilter::default)
                .listen("127.0.0.1:0")
                .listener(Incoming(rx))
                .configure(|options| options.max_connections = Some(1))
                .on_connected(async |session| session.send([42]).await.unwrap())
                .build()
                .unwrap()
                .with_admission(admission.clone());
            let slot = admission.try_acquire().unwrap();
            let ready = CancellationToken::new();
            ready.cancel();
            let (addresses, listeners) = old
                .start_hosted(&mut SharedListeners::default(), &ready)
                .await
                .unwrap();
            let (mut peer, stream) = duplex(32);
            tx.send(Box::new(stream)).await.unwrap();

            // The one-slot channel has room again only after the listener accepted the stream.
            drop(timeout(WAIT, tx.reserve()).await.unwrap().unwrap());

            old.retire();
            timeout(WAIT, tx.closed()).await.unwrap();
            timeout(WAIT, listeners.released()).await.unwrap();
            let rebound = std::net::TcpListener::bind(addresses[0].tcp().unwrap()).unwrap();
            assert_eq!(rebound.local_addr().unwrap(), addresses[0].tcp().unwrap());
            if raise_limit {
                options.max_connections = Some(2);
                admission.publish(&options);
                assert_eq!(timeout(WAIT, peer.read_u8()).await.unwrap().unwrap(), 42);
            }

            timeout(WAIT, old.shutdown()).await.unwrap();
            assert_eq!(
                timeout(WAIT, peer.read(&mut [0])).await.unwrap().unwrap(),
                0
            );
            drop(slot);
        }
    }

    #[tokio::test]
    async fn direct_connections_count_towards_the_replacement_limit() {
        let admission = Arc::new(Admission::new(&crate::ServerOptions::default()));
        let old = Server::builder(LineFilter::default)
            .build()
            .unwrap()
            .with_admission(admission.clone());
        let new = Server::builder(LineFilter::default)
            .configure(|options| options.max_connections = Some(1))
            .build()
            .unwrap()
            .with_admission(admission.clone());
        old.start().unwrap();
        let (peer, stream) = duplex(32);
        old.serve_connection(stream, ConnectionInfo::default())
            .unwrap();

        old.retire();
        admission.publish(new.info().options());
        new.start().unwrap();

        assert!(matches!(
            new.serve_connection(duplex(32).0, ConnectionInfo::default()),
            Err(Error::ConnectionLimit)
        ));
        drop(peer);
        timeout(WAIT, old.wait_drained()).await.unwrap();
        let (_peer, stream) = duplex(32);
        new.serve_connection(stream, ConnectionInfo::default())
            .unwrap();
        old.shutdown().await;
        timeout(WAIT, new.shutdown()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hosted_tcp_handover_preserves_the_owner_until_commit() {
        let ready = CancellationToken::new();
        ready.cancel();
        let old = tcp("127.0.0.1:0", 1);
        let (addresses, previous) = old
            .start_hosted(&mut SharedListeners::default(), &ready)
            .await
            .unwrap();
        let addr = addresses[0].tcp().unwrap();
        let activate = CancellationToken::new();
        let mut available = SharedListeners::default();
        available.extend(&previous);

        let staged = tcp(addr, 2);
        staged
            .start_hosted(&mut available, &activate)
            .await
            .unwrap();
        assert_eq!(greeting(addr).await, 1);
        let duplicate = tcp(addr, 3);
        assert!(matches!(
            duplicate.start_hosted(&mut available, &activate).await,
            Err(Error::Bind { .. })
        ));
        timeout(WAIT, staged.shutdown()).await.unwrap();
        assert_eq!(greeting(addr).await, 1);

        available.extend(&previous);
        let replacement = tcp(addr, 4);
        let (actual, retained) = replacement
            .start_hosted(&mut available, &activate)
            .await
            .unwrap();
        old.stop_accepting();
        activate.cancel();
        old.shutdown().await;

        assert_eq!(actual, addresses);
        assert_eq!(greeting(addr).await, 4);
        replacement.shutdown().await;

        available.extend(&retained);
        assert!(available.sockets.is_empty());
    }

    #[tokio::test]
    async fn hosted_tcp_does_not_ignore_bind_only_changes() {
        let ready = CancellationToken::new();
        ready.cancel();
        let old = tcp("127.0.0.1:0", 1);
        let (addresses, previous) = old
            .start_hosted(&mut SharedListeners::default(), &ready)
            .await
            .unwrap();
        let addr = addresses[0].tcp().unwrap();

        for change in [
            |options: &mut crate::ListenOptions| options.backlog += 1,
            |options: &mut crate::ListenOptions| options.reuse_port = true,
            |options: &mut crate::ListenOptions| options.socket_send_buffer_size = Some(8192),
            |options: &mut crate::ListenOptions| options.socket_receive_buffer_size = Some(8192),
        ] {
            let mut available = SharedListeners::default();
            available.extend(&previous);
            let new = Server::builder(LineFilter::default)
                .listen(addr)
                .configure(|options| change(&mut options.listeners[0]))
                .build()
                .unwrap();

            let result = new.start_hosted(&mut available, &ready).await;

            assert!(matches!(result, Err(Error::InvalidOptions(_))));
        }

        assert_eq!(greeting(addr).await, 1);
        old.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hosted_unix_handover_checks_file_identity() {
        let path = std::env::temp_dir().join(format!("ss-host-{}.sock", std::process::id()));
        let server = || {
            Server::builder(LineFilter::default)
                .listen_unix(&path)
                .build()
                .unwrap()
        };
        let ready = CancellationToken::new();
        ready.cancel();
        let old = server();
        let (_, mut available) = old
            .start_hosted(&mut SharedListeners::default(), &ready)
            .await
            .unwrap();
        let file_id = unix_socket_id(&path).unwrap();

        let activate = CancellationToken::new();
        let next = server();
        let (_, mut shared) = next.start_hosted(&mut available, &activate).await.unwrap();
        old.stop_accepting();
        activate.cancel();
        old.shutdown().await;
        assert_eq!(unix_socket_id(&path).unwrap(), file_id);

        std::fs::remove_file(&path).unwrap();
        let foreign = std::os::unix::net::UnixListener::bind(&path).unwrap();
        assert!(server().start_hosted(&mut shared, &ready).await.is_err());
        next.shutdown().await;
        assert!(path.exists());
        drop(foreign);
        std::fs::remove_file(path).unwrap();
    }
}
