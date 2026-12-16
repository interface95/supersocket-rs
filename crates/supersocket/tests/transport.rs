//! Tests of connections that do not come straight from a TCP listener: handed over from other
//! transports, or wrapped by stream layers.

mod common;

use std::{
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use common::{Client, WAIT, start};
use supersocket::{
    BoxStream, ConnectionInfo, ListenAddr, ListenOptions, Listener, PackageHandling, ServerBuilder,
    ServerStatus, SessionStatus, StreamLayer, prelude::*,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    sync::{mpsc, oneshot},
    time::timeout,
};

/// Echoes every line together with the address of the session.
fn echo_with_address() -> ServerBuilder<TextPackage> {
    Server::builder(LineFilter::default).on_package(async |session, package| {
        let reply = format!("{} {}\r\n", package.text, session.remote_addr());
        session.send(reply).await?;
        Ok(())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connections_from_other_transports_become_sessions() {
    // No listener at all: the connections come from elsewhere.
    let server = echo_with_address().build().unwrap();
    assert!(server.start().unwrap().is_empty());

    let (client, connection) = tokio::io::duplex(1024);
    let remote = "198.51.100.4:1234".parse().unwrap();
    let local = "192.0.2.1:4040".parse().unwrap();
    server
        .serve_connection(connection, ConnectionInfo::new(remote, local))
        .unwrap();
    let (reader, writer) = tokio::io::split(client);
    let mut client = Client::new(reader, writer);
    client.send(b"hello\r\n").await;
    assert_eq!(client.line().await, "hello 198.51.100.4:1234");
    assert_eq!(server.info().session_count(), 1);

    server.shutdown().await;
    client.expect_closed().await;
}

// A single worker lets the reader run up to its capacity wait before any handler can detach.
#[tokio::test]
async fn concurrent_detach_preserves_buffered_and_unread_bytes_at_capacity() {
    for (max_in_flight, input, buffered) in [
        (1, &b"RAW\r\nabc\r\ndef"[..], &b"abc\r\n"[..]),
        (2, b"PRE\r\nRAW\r\nabc\r\ndef", b""),
    ] {
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let server = Server::builder(LineFilter::default)
            .configure(|options| {
                // Exactly two lines fit in the first read.
                options.max_package_length = 10;
                options.package_handling = PackageHandling::Concurrent { max_in_flight };
            })
            .on_package(move |session, package| {
                let sender = sender.clone();
                async move {
                    if package.text == "PRE" {
                        session.closed().await;
                    } else if package.text == "RAW" {
                        sender.send(session.detach()?).unwrap();
                    }

                    Ok(())
                }
            })
            .build()
            .unwrap();
        server.start().unwrap();
        let stream = tokio::io::join(input, common::Stall);
        server
            .serve_connection(stream, ConnectionInfo::default())
            .unwrap();

        let detaching = timeout(WAIT, receiver.recv()).await.unwrap().unwrap();
        let detached = timeout(WAIT, detaching).await.unwrap().unwrap();
        assert_eq!(&detached.buffered[..], buffered);
        let mut tail = Vec::new();
        detached.into_stream().read_to_end(&mut tail).await.unwrap();

        assert_eq!(tail, b"abc\r\ndef");
        server.shutdown().await;
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unix_sockets_can_be_served() {
    use std::sync::Arc;
    use tokio::net::{UnixListener, UnixStream};

    let path = std::env::temp_dir().join(format!("supersocket-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let listener = UnixListener::bind(&path).unwrap();
    let server = Arc::new(echo_with_address().build().unwrap());
    server.start().unwrap();
    let accepting = tokio::spawn({
        let server = server.clone();
        async move {
            while let Ok((stream, _)) = listener.accept().await {
                server
                    .serve_connection(stream, ConnectionInfo::default())
                    .unwrap();
            }
        }
    });

    let (reader, writer) = UnixStream::connect(&path).await.unwrap().into_split();
    let mut client = Client::new(reader, writer);
    client.send(b"over a unix socket\r\n").await;
    assert_eq!(client.line().await, "over a unix socket 0.0.0.0:0");

    accepting.abort();
    server.shutdown().await;
    let _ = std::fs::remove_file(&path);
}

/// Writes its line first on every connection it wraps.
struct Banner(&'static str);

impl StreamLayer for Banner {
    async fn wrap(
        &self,
        mut stream: BoxStream,
        _connection: &ConnectionInfo,
    ) -> io::Result<BoxStream> {
        stream
            .write_all(format!("{}\r\n", self.0).as_bytes())
            .await?;
        Ok(stream)
    }
}

/// Refuses every connection.
struct Refuse;

impl StreamLayer for Refuse {
    async fn wrap(&self, _stream: BoxStream, connection: &ConnectionInfo) -> io::Result<BoxStream> {
        let message = format!("{} is not welcome", connection.remote_addr());
        Err(io::Error::new(io::ErrorKind::PermissionDenied, message))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_layers_wrap_connections_in_order() {
    let (server, address) = start(
        echo_with_address()
            .stream_layer(Banner("first"))
            .stream_layer(Banner("second")),
    );
    let mut client = Client::connect(address).await;
    assert_eq!(client.line().await, "first");
    assert_eq!(client.line().await, "second");
    client.send(b"hello\r\n").await;
    assert!(client.line().await.starts_with("hello 127.0.0.1:"));

    // Connections handed over go through the layers too.
    let (other, connection) = tokio::io::duplex(1024);
    server
        .serve_connection(connection, ConnectionInfo::default())
        .unwrap();
    let (reader, writer) = tokio::io::split(other);
    let mut other = Client::new(reader, writer);
    assert_eq!(other.line().await, "first");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_layer_drops_the_connection() {
    let (connected, mut sessions) = mpsc::unbounded_channel();
    let (server, address) = start(echo_with_address().stream_layer(Refuse).on_connected(
        move |session| {
            let connected = connected.clone();
            async move {
                let _ = connected.send(session.id());
            }
        },
    ));
    let mut client = Client::connect(address).await;
    client.expect_closed().await;
    assert!(sessions.try_recv().is_err());
    server.shutdown().await;
}

#[tokio::test]
async fn shutdown_cancels_pending_proxy_headers() {
    for layered in [false, true] {
        let (accepted, mut ready) = mpsc::unbounded_channel();
        let mut builder = echo_with_address()
            .listen("127.0.0.1:0")
            .configure(|options| {
                options.listeners[0].proxy_protocol = true;
                options.handshake_timeout = WAIT * 2;
            })
            .configure_socket(move |_| accepted.send(()).unwrap());
        if layered {
            builder = builder.stream_layer(Banner("welcome"));
        }

        let server = builder.build().unwrap();
        let address = server.start().unwrap()[0].tcp().unwrap();
        let _silent = tokio::net::TcpStream::connect(address).await.unwrap();
        timeout(WAIT, ready.recv()).await.unwrap().unwrap();

        timeout(WAIT, server.shutdown())
            .await
            .expect("shutdown waited for a PROXY header");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layers_see_the_data_that_arrived_with_a_proxy_header() {
    let listener = ListenOptions {
        proxy_protocol: true,
        ..ListenOptions::new("127.0.0.1:0")
    };
    let server = echo_with_address()
        .stream_layer(Banner("welcome"))
        .configure(|options| options.listeners.push(listener))
        .build()
        .unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();
    let mut client = Client::connect(address).await;
    client
        .send(b"PROXY TCP4 203.0.113.7 192.0.2.1 51000 4040\r\nhello\r\n")
        .await;
    assert_eq!(client.line().await, "welcome");
    assert_eq!(client.line().await, "hello 203.0.113.7:51000");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connections_are_refused_unless_the_server_runs() {
    let server = echo_with_address().build().unwrap();
    let refused = |server: &Server<TextPackage>| {
        let (_client, connection) = tokio::io::duplex(64);
        matches!(
            server.serve_connection(connection, ConnectionInfo::default()),
            Err(supersocket::Error::NotRunning)
        )
    };
    assert!(refused(&server));
    server.start().unwrap();
    server.shutdown().await;
    assert!(refused(&server));
}

#[tokio::test]
async fn idle_tcp_listeners_do_not_consume_connection_capacity() {
    let server = echo_with_address()
        .listen("127.0.0.1:0")
        .listen("127.0.0.1:0")
        .configure(|options| options.max_connections = Some(1))
        .build()
        .unwrap();
    server.start().unwrap();
    // Let both listener tasks start waiting for incoming TCP connections.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(server.info().session_count(), 0);

    let (client, connection) = tokio::io::duplex(1024);
    server
        .serve_connection(connection, ConnectionInfo::default())
        .expect("idle listeners must leave the connection capacity available");
    let (reader, writer) = tokio::io::split(client);
    let mut client = Client::new(reader, writer);
    client.send(b"hello\r\n").await;
    assert_eq!(client.line().await, "hello 0.0.0.0:0");

    let (_peer, extra) = tokio::io::duplex(64);
    assert!(matches!(
        server.serve_connection(extra, ConnectionInfo::default()),
        Err(supersocket::Error::ConnectionLimit)
    ));
    server.shutdown().await;
}

struct RefuseWithReply(mpsc::UnboundedSender<()>);

impl Middleware for RefuseWithReply {
    async fn register_session(&self, session: &Session) -> bool {
        session.send(b"access denied\r\n").await.unwrap();
        self.0.send(()).unwrap();
        false
    }
}

#[tokio::test]
async fn rejected_connections_obey_the_close_timeout() {
    let (refused, mut refusals) = mpsc::unbounded_channel();
    let server = echo_with_address()
        .middleware(RefuseWithReply(refused))
        .configure(|options| options.close_timeout = Duration::from_millis(50))
        .build()
        .unwrap();
    server.start().unwrap();
    server
        .serve_connection(common::Stall, ConnectionInfo::default())
        .unwrap();
    tokio::time::timeout(common::WAIT, refusals.recv())
        .await
        .expect("middleware did not reject the connection")
        .unwrap();

    tokio::time::timeout(common::WAIT, server.shutdown())
        .await
        .expect("a rejected connection that stops reading must not block shutdown");
}

type RegistrationEvents = Arc<Mutex<Vec<(&'static str, &'static str)>>>;

struct RegistrationProbe(&'static str, RegistrationEvents);

impl Middleware for RegistrationProbe {
    async fn register_session(&self, _session: &Session) -> bool {
        self.1.lock().unwrap().push(("register", self.0));
        true
    }

    async fn unregister_session(&self, session: &Session) {
        assert!(session.is_closed(), "rollback must see a closing session");
        self.1.lock().unwrap().push(("unregister", self.0));
    }
}

struct RegistrationAttempt(Arc<AtomicBool>);

impl Drop for RegistrationAttempt {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct PendingRegistration {
    entered: mpsc::UnboundedSender<Session>,
    cancelled: Arc<AtomicBool>,
    events: RegistrationEvents,
}

impl Middleware for PendingRegistration {
    async fn register_session(&self, session: &Session) -> bool {
        let _attempt = RegistrationAttempt(self.cancelled.clone());
        self.events.lock().unwrap().push(("register", "pending"));
        self.entered.send(session.clone()).unwrap();
        std::future::pending().await
    }

    async fn unregister_session(&self, _session: &Session) {
        self.events.lock().unwrap().push(("unregister", "pending"));
    }
}

async fn check_cancelled_registration(shutdown: bool) {
    let events = RegistrationEvents::default();
    let cancelled = Arc::new(AtomicBool::new(false));
    let (entered, mut entering) = mpsc::unbounded_channel();
    let server = echo_with_address()
        .require_handshake()
        .middleware(RegistrationProbe("first", events.clone()))
        .middleware(RegistrationProbe("second", events.clone()))
        .middleware(PendingRegistration {
            entered,
            cancelled: cancelled.clone(),
            events: events.clone(),
        })
        .configure(move |options| {
            options.max_connections = Some(1);
            options.handshake_timeout = if shutdown {
                Duration::from_secs(60)
            } else {
                Duration::from_millis(100)
            };
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (_peer, connection) = tokio::io::duplex(64);
    server
        .serve_connection(connection, ConnectionInfo::default())
        .unwrap();
    let session = tokio::time::timeout(common::WAIT, entering.recv())
        .await
        .unwrap()
        .unwrap();
    if shutdown {
        tokio::time::timeout(Duration::from_secs(1), server.shutdown())
            .await
            .expect("shutdown must cancel pending middleware registration");
    } else {
        tokio::time::timeout(Duration::from_secs(1), session.closed())
            .await
            .expect("middleware registration must obey the handshake deadline");
        // The timed-out registration must release its core connection slot as well.
        tokio::time::timeout(common::WAIT, async {
            loop {
                match server.serve_connection(common::Stall, ConnectionInfo::default()) {
                    Ok(()) => break,
                    Err(supersocket::Error::ConnectionLimit) => tokio::task::yield_now().await,
                    Err(error) => panic!("unexpected connection error: {error}"),
                }
            }
        })
        .await
        .unwrap();
        server.shutdown().await;
    }
    assert!(cancelled.load(Ordering::SeqCst));
    assert_eq!(
        *events.lock().unwrap(),
        [
            ("register", "first"),
            ("register", "second"),
            ("register", "pending"),
            ("unregister", "second"),
            ("unregister", "first"),
        ]
    );
    assert!(session.is_closed());
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_registration_obeys_handshake_timeout_and_rolls_back() {
    check_cancelled_registration(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_registration_is_cancelled_on_shutdown_and_rolls_back() {
    check_cancelled_registration(true).await;
}

#[tokio::test]
async fn rollback_cannot_block_sending_to_a_rejected_connection() {
    struct ReplyOnRollback(mpsc::UnboundedSender<io::Result<()>>);

    impl Middleware for ReplyOnRollback {
        async fn unregister_session(&self, session: &Session) {
            self.0.send(session.send(b"late").await).unwrap();
        }
    }

    let (refused, mut refusals) = mpsc::unbounded_channel();
    let (reply, mut replies) = mpsc::unbounded_channel();
    let server = echo_with_address()
        .middleware(ReplyOnRollback(reply))
        .middleware(RefuseWithReply(refused))
        .configure(|options| {
            options.send_buffer_limit = 1;
            options.close_timeout = WAIT * 2;
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, stream) = tokio::io::duplex(1);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    timeout(WAIT, refusals.recv()).await.unwrap().unwrap();

    // Keep the peer stalled until rollback has finished. The rejection is still queued.
    let result = timeout(WAIT, replies.recv())
        .await
        .expect("rollback blocked on a full send queue")
        .unwrap();
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);

    let mut bytes = Vec::new();
    timeout(WAIT, peer.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes, b"access denied\r\n");
    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registration_rollback_can_await_a_failed_detach() {
    struct AwaitHandover(mpsc::UnboundedSender<(Session, Option<supersocket::Detached>)>);

    impl Middleware for AwaitHandover {
        async fn unregister_session(&self, session: &Session) {
            let retained = session.clone();
            let pending = session
                .extensions()
                .remove::<supersocket::Detaching>()
                .unwrap();
            self.0.send((retained, pending.await)).unwrap();
        }
    }

    struct DetachAndReject;

    impl Middleware for DetachAndReject {
        async fn register_session(&self, session: &Session) -> bool {
            session.extensions().insert(session.detach().unwrap());
            false
        }
    }

    let (sender, mut rollback) = mpsc::unbounded_channel();
    let server = echo_with_address()
        .middleware(AwaitHandover(sender))
        .middleware(DetachAndReject)
        .build()
        .unwrap();
    server.start().unwrap();

    server
        .serve_connection(common::Stall, ConnectionInfo::default())
        .unwrap();
    let (retained, handed_over) = timeout(Duration::from_secs(1), rollback.recv())
        .await
        .expect("registration failure must resolve the handover before rollback")
        .unwrap();
    timeout(WAIT, server.shutdown()).await.unwrap();

    assert!(handed_over.is_none());
    assert_eq!(retained.status(), SessionStatus::Closed);
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test]
async fn shutdown_before_the_connection_task_runs_skips_both_events() {
    let (entered, mut connected) = mpsc::unbounded_channel();
    let (builder, mut closed) =
        common::track_close_reasons(echo_with_address().on_connected(move |_| {
            entered.send(()).unwrap();
            std::future::ready(())
        }));
    let server = builder.build().unwrap();

    // No yield on this thread until shutdown has cancelled the new session.
    server.start().unwrap();
    server
        .serve_connection(common::Stall, ConnectionInfo::default())
        .unwrap();
    server.shutdown().await;

    assert!(connected.try_recv().is_err());
    assert!(closed.try_recv().is_err());
    assert_eq!(server.info().session_count(), 0);
}

struct CloseOnRegister(mpsc::UnboundedSender<()>);

impl Middleware for CloseOnRegister {
    async fn register_session(&self, session: &Session) -> bool {
        session.close(CloseReason::LocalClosed);
        true
    }

    async fn unregister_session(&self, _session: &Session) {
        self.0.send(()).unwrap();
    }
}

#[tokio::test]
async fn closing_in_the_last_registration_unregisters_without_connecting() {
    let (sender, mut unregistered) = mpsc::unbounded_channel();
    let (builder, mut closed) =
        common::track_close_reasons(echo_with_address().middleware(CloseOnRegister(sender)));
    let server = builder.build().unwrap();
    server.start().unwrap();
    server
        .serve_connection(common::Stall, ConnectionInfo::default())
        .unwrap();

    timeout(WAIT, unregistered.recv()).await.unwrap().unwrap();
    server.shutdown().await;

    assert!(unregistered.try_recv().is_err());
    assert!(closed.try_recv().is_err());
}

// Keep the accept loop off the CPU until both the header and the handshake are in the socket.
#[tokio::test]
async fn closing_during_registration_skips_a_buffered_handshake() {
    use std::io::Write;

    let (sender, mut unregistered) = mpsc::unbounded_channel();
    let (called, mut calls) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .listen("127.0.0.1:0")
        .configure(|options| options.listeners[0].proxy_protocol = true)
        .require_handshake()
        .middleware(CloseOnRegister(sender))
        .on_package(move |session, _| {
            called.send(session.status()).unwrap();
            std::future::ready(Ok(()))
        })
        .build()
        .unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();
    let mut peer = std::net::TcpStream::connect(address).unwrap();

    peer.write_all(b"PROXY UNKNOWN\r\nhello\r\n").unwrap();
    timeout(WAIT, unregistered.recv()).await.unwrap().unwrap();
    server.shutdown().await;

    assert!(calls.try_recv().is_err());
    assert!(unregistered.try_recv().is_err());
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test]
async fn closing_synchronously_in_on_connected_still_fires_on_closed() {
    let (builder, mut closed) =
        common::track_close_reasons(echo_with_address().on_connected(|session| {
            session.close(CloseReason::LocalClosed);
            std::future::ready(())
        }));
    let server = builder.build().unwrap();
    server.start().unwrap();
    server
        .serve_connection(common::Stall, ConnectionInfo::default())
        .unwrap();

    let reason = common::next_reason(&mut closed).await;
    server.shutdown().await;

    assert_eq!(reason, CloseReason::LocalClosed);
    assert!(closed.try_recv().is_err());
}

struct Welcome {
    send_in_state: bool,
    blocked: mpsc::UnboundedSender<Session<Self>>,
}

impl Welcome {
    async fn send_welcome(session: &Session<Self>) {
        session.send(b"hello").await.unwrap();
        session.blocked.send(session.clone()).unwrap();
        let _ = session.send(b"world").await;
    }
}

impl SessionState for Welcome {
    async fn on_connected(session: &Session<Self>) {
        if session.send_in_state {
            Self::send_welcome(session).await;
        }
    }
}

async fn check_blocked_welcome(send_in_state: bool, reason: CloseReason) {
    let (blocked, mut sessions) = mpsc::unbounded_channel();
    let (builder, mut reasons) = common::track_close_reasons(
        Server::builder(LineFilter::default)
            .session_with(move |_| Welcome {
                send_in_state,
                blocked: blocked.clone(),
            })
            .configure(|options| {
                options.send_buffer_limit = 1;
                options.close_timeout = Duration::from_millis(20);
            })
            .on_connected(async |session| {
                if session.send_in_state {
                    // This callback must be skipped when the state hook was cancelled.
                    session.blocked.send(session.clone()).unwrap();
                } else {
                    Welcome::send_welcome(&session).await;
                }
            }),
    );
    let server = builder.build().unwrap();
    server.start().unwrap();
    server
        .serve_connection(common::Stall, ConnectionInfo::default())
        .unwrap();
    let session = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();
    assert_eq!(
        session.try_send(b"full").unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    if reason == CloseReason::LocalClosed {
        session.close(reason);
        let closed = timeout(Duration::from_secs(1), reasons.recv())
            .await
            .expect("local close must cancel the connected callback");
        assert_eq!(closed, Some(reason));
    }

    timeout(Duration::from_secs(1), server.shutdown())
        .await
        .expect("shutdown must cancel the connected callback");

    if reason == CloseReason::ServerShutdown {
        assert_eq!(reasons.try_recv().unwrap(), reason);
    }

    assert!(sessions.try_recv().is_err());
    assert!(reasons.try_recv().is_err());
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_cancels_a_blocked_connected_send() {
    check_blocked_welcome(false, CloseReason::ServerShutdown).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_close_cancels_a_blocked_state_connected_send() {
    check_blocked_welcome(true, CloseReason::LocalClosed).await;
}

struct FailedWriter {
    panic_on_write: bool,
}

impl AsyncRead for FailedWriter {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Pending
    }
}

impl AsyncWrite for FailedWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        assert!(!self.panic_on_write, "transport panicked");
        Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Pending
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_failure_closes_session_even_if_transport_shutdown_stalls() {
    check_writer_failure(false, CloseReason::SocketError).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panicking_writer_does_not_leave_the_session_waiting_for_input() {
    check_writer_failure(true, CloseReason::InternalError).await;
}

async fn check_writer_failure(panic_on_write: bool, expected: CloseReason) {
    let (builder, mut reasons) =
        common::track_close_reasons(echo_with_address().on_connected(async |session| {
            session.send(b"hello").await.unwrap();
        }));
    let server = builder.build().unwrap();
    server.start().unwrap();
    server
        .serve_connection(FailedWriter { panic_on_write }, ConnectionInfo::default())
        .unwrap();
    let reason = tokio::time::timeout(Duration::from_secs(1), reasons.recv())
        .await
        .expect("a failed writer must close the session before transport shutdown")
        .unwrap();
    assert_eq!(reason, expected);
    assert_eq!(server.info().session_count(), 0);
    server.shutdown().await;
}

struct ReportUnregistration(mpsc::UnboundedSender<()>);

impl Middleware for ReportUnregistration {
    async fn unregister_session(&self, _session: &Session) {
        self.0.send(()).unwrap();
    }
}

async fn check_blocked_error_reply(
    handling: PackageHandling,
    handshake: bool,
    reason: CloseReason,
) {
    let (entered, mut errors) = mpsc::unbounded_channel();
    let (sender, mut unregistered) = mpsc::unbounded_channel();
    let mut builder = Server::builder(LineFilter::default)
        .middleware(ReportUnregistration(sender))
        .configure(|options| {
            options.package_handling = handling;
            options.send_buffer_limit = 1;
            options.close_timeout = Duration::from_millis(20);
            if reason == CloseReason::Timeout {
                options.package_handling_timeout = Duration::from_millis(80);
            }
        })
        .on_package(async |session, _| {
            session.send(b"AB").await?;
            Err("forced failure".into())
        })
        .on_error(move |session, _| {
            let entered = entered.clone();
            async move {
                let (sent, reply) = oneshot::channel();
                entered.send((session.clone(), reply)).unwrap();
                sent.send(session.send(b"C").await).unwrap();
                ErrorAction::Close
            }
        });
    if handshake {
        builder = builder.require_handshake();
    }

    let (builder, mut reasons) = common::track_close_reasons(builder);
    let server = builder.build().unwrap();
    server.start().unwrap();

    // The peer never reads, so the first two bytes cannot drain through a one-byte pipe.
    let (mut peer, connection) = tokio::io::duplex(1);
    server
        .serve_connection(connection, ConnectionInfo::default())
        .unwrap();
    peer.write_all(b"fail\r\n").await.unwrap();
    let (session, mut reply) = timeout(WAIT, errors.recv()).await.unwrap().unwrap();
    assert_eq!(
        session.try_send(b"full").unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    if matches!(reason, CloseReason::RemoteClosed | CloseReason::Timeout) {
        peer.shutdown().await.unwrap();
    } else if reason == CloseReason::LocalClosed {
        session.close(reason);
    }

    if reason != CloseReason::ServerShutdown {
        let closed = timeout(Duration::from_secs(1), reasons.recv())
            .await
            .expect("ending a read loop must cancel the blocked error callback");
        assert_eq!(closed, Some(reason));
    }

    timeout(Duration::from_secs(1), server.shutdown())
        .await
        .expect("shutdown must cancel the error callback");

    assert!(matches!(
        reply.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    assert_eq!(unregistered.try_recv(), Ok(()));
    assert!(unregistered.try_recv().is_err());
    if !handshake && reason == CloseReason::ServerShutdown {
        assert_eq!(reasons.try_recv(), Ok(reason));
    }

    assert!(reasons.try_recv().is_err());
    assert_eq!(session.status(), SessionStatus::Closed);
    assert_eq!(server.info().session_count(), 0);
    assert_eq!(server.status(), ServerStatus::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_cancels_a_blocked_error_reply() {
    check_blocked_error_reply(PackageHandling::Serial, false, CloseReason::ServerShutdown).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_close_cancels_a_blocked_error_reply_in_a_concurrent_handler() {
    check_blocked_error_reply(
        PackageHandling::Concurrent { max_in_flight: 1 },
        false,
        CloseReason::LocalClosed,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_eof_cancels_a_blocked_concurrent_error_reply() {
    check_blocked_error_reply(
        PackageHandling::Concurrent { max_in_flight: 2 },
        false,
        CloseReason::RemoteClosed,
    )
    .await;
}

// At capacity the server cannot observe the half-close until the callback finishes.
#[tokio::test]
async fn error_replies_time_out_when_the_reader_is_at_capacity() {
    for handling in [
        PackageHandling::Serial,
        PackageHandling::Concurrent { max_in_flight: 1 },
    ] {
        check_blocked_error_reply(handling, false, CloseReason::Timeout).await;
    }
}

// On one worker the reader reaches EOF before the spawned handler runs.
#[tokio::test]
async fn errors_after_eof_can_reply_but_cannot_block_the_drain() {
    let (builder, mut reasons) = common::track_close_reasons(
        Server::builder(LineFilter::default)
            .configure(|options| {
                options.package_handling = PackageHandling::Concurrent { max_in_flight: 2 };
                options.max_connections = Some(1);
            })
            .on_package(async |_, _| Err("late failure".into()))
            .on_error(async |session, _| {
                session.send(b"error").await.unwrap();
                std::future::pending().await
            }),
    );
    let server = builder.build().unwrap();
    server.start().unwrap();
    let (mut peer, stream) = tokio::io::duplex(64);

    peer.write_all(b"fail\r\n").await.unwrap();
    peer.shutdown().await.unwrap();
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    let reason = timeout(Duration::from_secs(1), reasons.recv())
        .await
        .unwrap();
    let mut reply = Vec::new();
    peer.read_to_end(&mut reply).await.unwrap();

    assert_eq!(reason, Some(CloseReason::RemoteClosed));
    assert_eq!(reply, b"error");
    server
        .serve_connection(common::Stall, ConnectionInfo::default())
        .unwrap();
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_cancels_a_blocked_error_reply_during_a_handshake() {
    check_blocked_error_reply(PackageHandling::Serial, true, CloseReason::ServerShutdown).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panicking_error_callback_is_isolated_and_skipped_once_closing() {
    let (entered, mut calls) = mpsc::unbounded_channel();
    let (builder, mut reasons) = common::track_close_reasons(
        Server::builder(LineFilter::default)
            .on_package(async |session, package| {
                if package.text == "close" {
                    session.close(CloseReason::LocalClosed);
                }

                Err("forced failure".into())
            })
            .on_error(move |session, _| -> std::future::Ready<ErrorAction> {
                entered.send(session.is_closed()).unwrap();
                panic!("error callback panicked before returning its future");
            }),
    );
    let (server, address) = start(builder);
    let mut client = Client::connect(address).await;

    client.send(b"fail\r\nclose\r\n").await;
    let reason = common::next_reason(&mut reasons).await;
    server.shutdown().await;

    assert_eq!(reason, CloseReason::LocalClosed);
    assert_eq!(calls.try_recv(), Ok(false));
    assert!(calls.try_recv().is_err());
}

async fn check_poisoned_reader(handshake: bool) {
    // Reproduce a writer unwinding before the reader acquires the shared split lock.
    let (reader, mut writer) = tokio::io::split(FailedWriter {
        panic_on_write: true,
    });
    let write = supersocket::connection::catch_panic(writer.write_all(b"hello")).await;
    assert!(write.is_err());

    let (sender, mut unregistered) = mpsc::unbounded_channel();
    let mut builder = echo_with_address().middleware(ReportUnregistration(sender));
    if handshake {
        builder = builder.require_handshake();
    }

    let (builder, mut reasons) = common::track_close_reasons(builder);
    let server = builder.build().unwrap();
    server.start().unwrap();
    server
        .serve_connection(
            tokio::io::join(reader, common::Stall),
            ConnectionInfo::default(),
        )
        .unwrap();

    timeout(Duration::from_secs(1), unregistered.recv())
        .await
        .expect("read panic skipped middleware unregistration")
        .unwrap();
    timeout(WAIT, server.shutdown()).await.unwrap();

    assert!(unregistered.try_recv().is_err());
    if !handshake {
        assert_eq!(reasons.try_recv().unwrap(), CloseReason::InternalError);
    }

    assert!(reasons.try_recv().is_err());
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_poisoned_reader_runs_session_cleanup_once() {
    check_poisoned_reader(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_poisoned_handshake_reader_unregisters_without_connecting() {
    check_poisoned_reader(true).await;
}

/// Waits for a preamble that never comes.
struct WaitForever;

impl StreamLayer for WaitForever {
    async fn wrap(
        &self,
        mut stream: BoxStream,
        _connection: &ConnectionInfo,
    ) -> io::Result<BoxStream> {
        let mut preamble = Vec::new();
        stream.read_to_end(&mut preamble).await?;
        Ok(stream)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_layers_must_finish_within_the_handshake_timeout() {
    let limit = Duration::from_millis(200);
    let (server, address) = start(
        echo_with_address()
            .stream_layer(WaitForever)
            .configure(|options| options.handshake_timeout = limit),
    );
    // The server's deadline can start before connect() resumes here.
    let started = Instant::now();
    let mut client = Client::connect(address).await;
    client.expect_closed().await;
    assert!(started.elapsed() >= limit);
    server.shutdown().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_a_unix_listener_preserves_a_replacement_at_the_same_path() {
    let path = std::env::temp_dir().join(format!("supersocket-roll-{}.sock", std::process::id()));
    let old = path.with_extension("old");
    let first = echo_with_address().listen_unix(&path).build().unwrap();
    let second = echo_with_address().listen_unix(&path).build().unwrap();
    first.start().unwrap();
    std::fs::rename(&path, &old).unwrap();
    second.start().unwrap();

    first.shutdown().await;
    std::fs::remove_file(&old).unwrap();
    let stream = tokio::net::UnixStream::connect(&path).await.unwrap();
    drop(stream);
    second.shutdown().await;

    assert!(!path.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn closing_a_unix_listener_preserves_a_regular_file() {
    let path = std::env::temp_dir().join(format!("supersocket-file-{}.sock", std::process::id()));
    let server = echo_with_address().listen_unix(&path).build().unwrap();
    server.start().unwrap();

    std::fs::remove_file(&path).unwrap();
    std::fs::write(&path, b"replacement").unwrap();
    server.shutdown().await;

    assert_eq!(std::fs::read(&path).unwrap(), b"replacement");
    std::fs::remove_file(path).unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unix_socket_listeners_come_from_the_options() {
    let path = std::env::temp_dir().join(format!("supersocket-listen-{}.sock", std::process::id()));
    // A socket file left behind by an earlier run does not stop the listener.
    drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
    assert!(path.exists());

    let server = echo_with_address().listen_unix(&path).build().unwrap();
    let addresses = server.start().unwrap();
    assert_eq!(addresses, [ListenAddr::Unix(path.clone())]);
    assert_eq!(addresses[0].unix(), Some(path.as_path()));
    assert_eq!(addresses[0].tcp(), None);

    let stream = tokio::net::UnixStream::connect(&path).await.unwrap();
    let (reader, writer) = stream.into_split();
    let mut client = Client::new(reader, writer);
    client.send(b"hello\r\n").await;
    // There are no IP addresses on a Unix socket.
    assert_eq!(client.line().await, "hello 0.0.0.0:0");
    assert_eq!(server.info().session_count(), 1);

    server.shutdown().await;
    client.expect_closed().await;
    assert!(
        !path.exists(),
        "the socket file is removed once the listener closes"
    );
}

/// Serves the streams sent through a channel, as a listener of another transport would.
struct InMemory(mpsc::Receiver<BoxStream>);

impl Listener for InMemory {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other("memory".into())
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        let remote = "198.51.100.4:1234".parse().unwrap();
        let local = "192.0.2.1:4040".parse().unwrap();
        Ok(self
            .0
            .recv()
            .await
            .map(|stream| (stream, ConnectionInfo::new(remote, local))))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn custom_listeners_serve_connections_until_they_end() {
    let (sender, receiver) = mpsc::channel(4);
    let server = echo_with_address()
        .listener(InMemory(receiver))
        .build()
        .unwrap();
    assert_eq!(
        server.start().unwrap(),
        [ListenAddr::Other("memory".into())]
    );

    let (client, connection) = tokio::io::duplex(1024);
    sender
        .send(Box::new(connection) as BoxStream)
        .await
        .unwrap();
    let (reader, writer) = tokio::io::split(client);
    let mut client = Client::new(reader, writer);
    client.send(b"hi\r\n").await;
    assert_eq!(client.line().await, "hi 198.51.100.4:1234");

    // The listener ending does not stop the server: the session goes on.
    drop(sender);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(server.status(), ServerStatus::Running);
    client.send(b"still here\r\n").await;
    assert_eq!(client.line().await, "still here 198.51.100.4:1234");

    server.shutdown().await;
    client.expect_closed().await;
}

#[tokio::test]
async fn stop_accepting_discards_a_connection_returned_during_cancellation() {
    struct LastAccept(mpsc::Receiver<(Server<TextPackage>, BoxStream)>);

    impl Listener for LastAccept {
        fn local_addr(&self) -> ListenAddr {
            ListenAddr::Other("last".into())
        }

        async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
            let Some((server, stream)) = self.0.recv().await else {
                return Ok(None);
            };

            // Stop inside the winning accept poll, before it returns the new stream.
            server.stop_accepting();
            Ok(Some((stream, ConnectionInfo::default())))
        }
    }

    let (sender, receiver) = mpsc::channel(1);
    let server = Server::builder(LineFilter::default)
        .listener(LastAccept(receiver))
        .on_connected(async |session| session.send(b"x").await.unwrap())
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, stream) = tokio::io::duplex(32);
    sender
        .send((server.clone(), Box::new(stream)))
        .await
        .unwrap();

    let received = timeout(WAIT, peer.read(&mut [0])).await.unwrap().unwrap();
    assert_eq!(received, 0);

    // Explicit handovers remain usable after the listeners stop.
    let (mut peer, stream) = tokio::io::duplex(32);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    assert_eq!(timeout(WAIT, peer.read_u8()).await.unwrap().unwrap(), b'x');
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn custom_listeners_stop_with_stop_accepting() {
    let (sender, receiver) = mpsc::channel(4);
    let server = echo_with_address()
        .listener(InMemory(receiver))
        .build()
        .unwrap();
    server.start().unwrap();

    let (client, connection) = tokio::io::duplex(1024);
    sender
        .send(Box::new(connection) as BoxStream)
        .await
        .unwrap();
    let (reader, writer) = tokio::io::split(client);
    let mut client = Client::new(reader, writer);
    client.send(b"hi\r\n").await;
    assert_eq!(client.line().await, "hi 198.51.100.4:1234");

    // Stopping acceptance drops the listener, which the sender notices, while the session lives.
    server.stop_accepting();
    timeout(WAIT, sender.closed())
        .await
        .expect("the listener was not dropped");
    client.send(b"draining\r\n").await;
    assert_eq!(client.line().await, "draining 198.51.100.4:1234");

    server.shutdown().await;
    client.expect_closed().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_start_leaves_no_unix_socket_file_behind() {
    let path = std::env::temp_dir().join(format!(
        "supersocket-failed-start-{}.sock",
        std::process::id()
    ));
    // A TCP listener after the Unix one fails to bind: its port is taken.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let server = echo_with_address()
        .listen_unix(&path)
        .listen(taken.local_addr().unwrap())
        .build()
        .unwrap();
    assert!(matches!(
        server.start(),
        Err(supersocket::Error::Bind { .. })
    ));
    assert!(!path.exists(), "the socket file was left behind");
    assert_eq!(server.status(), ServerStatus::Idle);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_unix_socket_in_use_is_not_taken_over() {
    let path = std::env::temp_dir().join(format!("supersocket-in-use-{}.sock", std::process::id()));
    let first = echo_with_address().listen_unix(&path).build().unwrap();
    first.start().unwrap();

    let second = echo_with_address().listen_unix(&path).build().unwrap();
    match second.start() {
        Err(supersocket::Error::Bind { source, .. }) => {
            assert_eq!(source.kind(), io::ErrorKind::AddrInUse, "{source}");
        }
        other => panic!("expected a bind error, got {other:?}"),
    }

    // The first server still serves, and still owns the socket file.
    let stream = tokio::net::UnixStream::connect(&path).await.unwrap();
    let (reader, writer) = stream.into_split();
    let mut client = Client::new(reader, writer);
    client.send(b"hello\r\n").await;
    assert_eq!(client.line().await, "hello 0.0.0.0:0");
    assert!(path.exists());
    first.shutdown().await;
    assert!(!path.exists());
}

#[tokio::test]
async fn a_pending_error_reply_counts_synchronous_work_before_yielding() {
    let (builder, mut reasons) = common::track_close_reasons(
        Server::builder(LineFilter::default)
            .configure(|options| options.package_handling_timeout = Duration::from_millis(25))
            .on_package(async |_, _| Err("failed".into()))
            .on_error(async |_, _| {
                std::thread::sleep(Duration::from_millis(45));
                tokio::task::yield_now().await;
                ErrorAction::Close
            }),
    );
    let server = builder.build().unwrap();
    server.start().unwrap();
    let (mut peer, stream) = tokio::io::duplex(128);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    peer.write_all(b"bad\r\n").await.unwrap();
    assert_eq!(
        common::next_reason(&mut reasons).await,
        CloseReason::Timeout
    );
    server.shutdown().await;
}

#[tokio::test]
async fn a_pending_handler_counts_synchronous_work_before_yielding() {
    let (sender, mut errors) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .configure(|options| options.package_handling_timeout = Duration::from_millis(25))
        .on_package(async |_, _| {
            std::thread::sleep(Duration::from_millis(45));
            tokio::task::yield_now().await;
            Ok(())
        })
        .on_error(move |_, error| {
            sender.send(error).unwrap();
            std::future::ready(ErrorAction::Continue)
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, stream) = tokio::io::duplex(128);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();

    // The first package is decoded right after a read, the second from bytes already read.
    peer.write_all(b"one\r\ntwo\r\n").await.unwrap();

    for _ in 0..2 {
        let error = timeout(WAIT, errors.recv()).await.unwrap().unwrap();
        assert!(matches!(error, PackageError::Timeout(_)), "{error}");
    }

    server.shutdown().await;
}

#[tokio::test]
async fn a_buffered_package_is_not_charged_for_earlier_handlers() {
    let server = Server::builder(LineFilter::default)
        .configure(|options| options.package_handling_timeout = Duration::from_millis(300))
        .on_package(async |session, package| {
            // Each handler stays well within the limit, but not both together.
            if package.text == "first" {
                tokio::time::sleep(Duration::from_millis(200)).await;
            } else {
                std::thread::sleep(Duration::from_millis(120));
                tokio::task::yield_now().await;
            }

            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .on_error(async |session, error| {
            let _ = session.send(format!("{error}\r\n")).await;
            ErrorAction::Continue
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (peer, stream) = tokio::io::duplex(128);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    let (reader, writer) = tokio::io::split(peer);
    let mut client = Client::new(reader, writer);

    // One write, so that the second package is decoded from bytes already read.
    client.send(b"first\r\nsecond\r\n").await;

    assert_eq!(client.line().await, "first");
    assert_eq!(client.line().await, "second");
    server.shutdown().await;
}

#[tokio::test]
async fn a_serial_handler_counts_its_limit_from_the_read_that_completed_the_package() {
    let server = Server::builder(LineFilter::default)
        .configure(|options| {
            options.package_handling = PackageHandling::Serial;
            options.package_handling_timeout = Duration::from_millis(100);
        })
        .on_package(async |session, package| {
            // Wait briefly, so that the handler does not finish on its first poll.
            tokio::time::sleep(Duration::from_millis(10)).await;
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .on_error(async |session, error| {
            let _ = session.send(format!("{error}\r\n")).await;
            ErrorAction::Continue
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (peer, stream) = tokio::io::duplex(128);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    let (reader, writer) = tokio::io::split(peer);
    let mut client = Client::new(reader, writer);

    // The first read leaves the package incomplete for longer than the limit.
    client.send(b"hal").await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    client.send(b"f\r\n").await;

    assert_eq!(client.line().await, "half");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serial_handler_flushes_queued_writes_when_yielding_on_another_future() {
    let (ack_tx, ack_rx) = oneshot::channel();
    let ack_rx = Arc::new(Mutex::new(Some(ack_rx)));
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .configure(|options| options.package_handling = PackageHandling::Serial)
            .on_package(move |session, _| {
                let ack = ack_rx.lock().unwrap().take().expect("handled once");
                async move {
                    session.send("step1\r\n").await?;
                    ack.await.unwrap();
                    session.send("step2\r\n").await?;
                    Ok(())
                }
            }),
    );
    let mut client = Client::connect(address).await;

    client.send(b"go\r\n").await;
    assert_eq!(client.line().await, "step1");
    ack_tx.send(()).unwrap();
    assert_eq!(client.line().await, "step2");

    server.shutdown().await;
    client.expect_closed().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn off_task_sends_flush_to_an_idle_session_that_has_never_sent() {
    let (connected, mut sessions) = mpsc::unbounded_channel();
    let (server, address) = start(Server::builder(LineFilter::default).on_connected(
        move |session| {
            connected.send(session).unwrap();
            std::future::ready(())
        },
    ));
    let mut client = Client::connect(address).await;
    let session = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();
    // Let the connection task park in its initial idle read poll before pushing from off-task.
    tokio::time::sleep(Duration::from_millis(20)).await;

    let pushed = tokio::spawn(async move {
        session.send("pushed\r\n").await.unwrap();
        session
    });
    assert_eq!(client.line().await, "pushed");

    let session = pushed.await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    session.send("again\r\n").await.unwrap();
    assert_eq!(client.line().await, "again");

    server.shutdown().await;
    client.expect_closed().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serial_handler_drains_backpressure_across_sequential_sends() {
    let expected: Vec<u8> = (0u8..10).flat_map(|index| [b'a' + index; 128]).collect();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .configure(|options| {
                options.package_handling = PackageHandling::Serial;
                options.send_buffer_limit = 64;
            })
            .on_package(async |session, _| {
                for index in 0u8..10 {
                    let chunk = [b'a' + index; 128];
                    session.send(chunk).await?;
                }

                Ok(())
            }),
    );

    // Exercise both a tight in-memory pipe and a real TCP socket under the 64-byte queue limit.
    let (peer, stream) = tokio::io::duplex(64);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    let (reader, writer) = tokio::io::split(peer);
    let mut duplex_client = Client::new(reader, writer);
    duplex_client.send(b"burst\r\n").await;
    assert_eq!(duplex_client.bytes(expected.len()).await, expected);

    let mut tcp_client = Client::connect(address).await;
    tcp_client.send(b"burst\r\n").await;
    assert_eq!(tcp_client.bytes(expected.len()).await, expected);

    server.shutdown().await;
}
