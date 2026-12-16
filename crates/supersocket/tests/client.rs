//! Tests of the client against the server.

mod common;

use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
    time::{Duration, Instant},
};

use common::{WAIT, next_reason, start, track_close_reasons};
use supersocket::{
    FixedHeaderFilter, FixedHeaderProtocol, ServerBuilder,
    bytes::{BufMut, Bytes, BytesMut},
    client::{
        ClientCloseReason, Connection, Connector, DatagramFilter, Endpoint, ReadError,
        TypedClientSender, UdpClient,
    },
    prelude::*,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, UdpSocket},
    sync::mpsc,
    time::timeout,
};

fn echo_lines() -> ServerBuilder<TextPackage> {
    Server::builder(LineFilter::default).on_package(async |session, package| {
        session.send(format!("{}\r\n", package.text)).await?;
        Ok(())
    })
}

async fn connect(address: SocketAddr) -> EasyClient<TextPackage> {
    EasyClient::builder(LineFilter::default)
        .connect(address)
        .await
        .unwrap()
}

async fn receive_text(client: &mut EasyClient<TextPackage>) -> Option<String> {
    timeout(WAIT, client.receive())
        .await
        .expect("timed out waiting for a package")
        .unwrap()
        .map(|package| package.text)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receives_replies_by_pulling() {
    let (server, address) = start(echo_lines());
    let mut client = connect(address).await;

    client.send("hello\r\nworld\r\n").await.unwrap();
    assert_eq!(receive_text(&mut client).await.as_deref(), Some("hello"));
    assert_eq!(receive_text(&mut client).await.as_deref(), Some("world"));
    assert_eq!(client.peer_addr(), Some(address));
    assert!(client.local_addr().is_some());

    client.close().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hands_packages_to_a_handler_and_closes_cleanly() {
    let (builder, mut reasons) = track_close_reasons(echo_lines());
    let (server, address) = start(builder);
    let (packages, mut received) = mpsc::unbounded_channel();

    let sender = connect(address)
        .await
        .start_receive(move |_sender, package: TextPackage| {
            let packages = packages.clone();
            async move {
                let _ = packages.send(package.text);
            }
        });
    for line in ["one", "two", "three"] {
        sender.send(format!("{line}\r\n")).await.unwrap();
    }
    for expected in ["one", "two", "three"] {
        let text = timeout(WAIT, received.recv()).await.unwrap().unwrap();
        assert_eq!(text, expected);
    }

    sender.close().await;
    assert!(sender.is_closed());
    assert_eq!(next_reason(&mut reasons).await, CloseReason::RemoteClosed);
    timeout(WAIT, sender.closed()).await.unwrap();
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receiving_recovers_from_handler_construction_and_poll_panics() {
    let (server, address) = start(echo_lines());
    let (packages, mut received) = mpsc::unbounded_channel();
    // Handlers need Send, but not Sync. Keep this contract while wrapping both panic sites.
    let calls = std::cell::Cell::new(0);
    let sender = connect(address)
        .await
        .start_receive(move |_sender, package: TextPackage| {
            calls.set(calls.get() + 1);
            assert_ne!(
                package.text, "construction panic",
                "before returning a future"
            );
            if package.text == "healthy" {
                assert_eq!(calls.get(), 3);
            }
            let packages = packages.clone();
            async move {
                if package.text == "poll panic" {
                    tokio::task::yield_now().await;
                    panic!("while polling the future");
                }
                packages.send(package.text).unwrap();
            }
        });
    sender
        .send("construction panic\r\npoll panic\r\nhealthy\r\n")
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, received.recv()).await.unwrap().as_deref(),
        Some("healthy")
    );
    sender.close().await;
    server.shutdown().await;
}

struct HandlerLifetime(mpsc::UnboundedSender<()>);

impl Drop for HandlerLifetime {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receiving_drops_a_pending_handler_when_the_client_closes() {
    let (server, address) = start(echo_lines());
    let (started, mut entered) = mpsc::unbounded_channel();
    let (done, mut dropped) = mpsc::unbounded_channel();
    let sender = connect(address)
        .await
        .start_receive(move |_sender, _package| {
            let started = started.clone();
            let done = done.clone();
            async move {
                let _lifetime = HandlerLifetime(done);
                started.send(()).unwrap();
                std::future::pending::<()>().await;
            }
        });
    sender.send("start\r\n").await.unwrap();
    timeout(WAIT, entered.recv()).await.unwrap().unwrap();
    timeout(WAIT, sender.close()).await.unwrap();
    timeout(WAIT, dropped.recv())
        .await
        .expect("closing left the handler running")
        .unwrap();
    server.shutdown().await;
}

struct ReadPanic;

impl AsyncRead for ReadPanic {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        panic!("custom stream read panicked");
    }
}

impl Connector for ReadPanic {
    async fn connect(&self, _: &Endpoint, _: Option<Connection>) -> io::Result<Connection> {
        Ok(Connection::new(tokio::io::join(
            ReadPanic,
            tokio::io::sink(),
        )))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receiving_closes_the_sender_when_the_receive_task_panics() {
    let sender = EasyClient::builder(LineFilter::default)
        .proxy(ReadPanic)
        .connect("127.0.0.1:1")
        .await
        .unwrap()
        .start_receive(|_, _| async {});
    timeout(WAIT, sender.closed())
        .await
        .expect("a failed receive task left the sender open");
    assert_eq!(
        sender.send("late\r\n").await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[derive(Clone, Copy)]
enum WriteFailure {
    BrokenPipe,
    StalledWithFailedShutdown,
    Panic,
}

impl AsyncWrite for WriteFailure {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, _: &[u8]) -> Poll<io::Result<usize>> {
        match *self {
            Self::StalledWithFailedShutdown => Poll::Pending,
            Self::BrokenPipe => Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
            Self::Panic => panic!("custom stream write panicked"),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        if matches!(*self, Self::StalledWithFailedShutdown) {
            return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
        }
        Poll::Ready(Ok(()))
    }
}

impl Connector for WriteFailure {
    async fn connect(&self, _: &Endpoint, _: Option<Connection>) -> io::Result<Connection> {
        Ok(Connection::new(tokio::io::join(&b"hello\r\n"[..], *self)))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receiving_drops_a_pending_handler_when_the_writer_fails() {
    let (started, mut entered) = mpsc::unbounded_channel();
    let (done, mut dropped) = mpsc::unbounded_channel();
    let sender = EasyClient::builder(LineFilter::default)
        .proxy(WriteFailure::BrokenPipe)
        .connect("127.0.0.1:1")
        .await
        .unwrap()
        .start_receive(move |_sender, _package| {
            let started = started.clone();
            let done = done.clone();
            async move {
                let _lifetime = HandlerLifetime(done);
                started.send(()).unwrap();
                std::future::pending::<()>().await;
            }
        });
    timeout(WAIT, entered.recv()).await.unwrap().unwrap();
    sender.send("fails\r\n").await.unwrap();
    timeout(WAIT, sender.closed()).await.unwrap();
    timeout(WAIT, dropped.recv())
        .await
        .expect("a write failure left the handler running")
        .unwrap();
}

#[tokio::test]
async fn a_writer_panic_releases_waiters_and_rejects_later_sends() {
    for limit in [1, 2] {
        let client = EasyClient::builder(LineFilter::default)
            .proxy(WriteFailure::Panic)
            .configure(|options| options.send_buffer_limit = limit)
            .connect("127.0.0.1:1")
            .await
            .unwrap();
        let sender = client.sender();

        // On this runtime the writer cannot run until the next wait. With a limit of
        // one the next send is already waiting for room when the writer panics.
        sender.send(b"a").await.unwrap();
        if limit == 1 {
            let error = timeout(WAIT, sender.send(b"b"))
                .await
                .expect("the writer left a sender waiting for room")
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        }

        timeout(WAIT, sender.closed()).await.unwrap();
        assert_eq!(
            sender.try_send(b"c").unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_eq!(
            timeout(WAIT, sender.send(b"d"))
                .await
                .unwrap()
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
    }
}

#[test]
fn shutting_down_before_the_writer_first_runs_closes_the_queue() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let client = runtime
        .block_on(
            EasyClient::builder(LineFilter::default)
                .proxy(StallConnector)
                .connect("127.0.0.1:1"),
        )
        .unwrap();

    drop(runtime);

    assert!(client.sender().is_closed());
    assert_eq!(
        client.sender().try_send(b"late").unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_every_sender_closes_a_receiving_client() {
    let (lines, mut received) = mpsc::unbounded_channel();
    let (builder, mut reasons) = track_close_reasons(
        Server::builder(LineFilter::default).on_package(move |_session, package: TextPackage| {
            let lines = lines.clone();
            async move {
                let _ = lines.send(package.text);
                Ok(())
            }
        }),
    );
    let (server, address) = start(builder);

    let sender = connect(address)
        .await
        .start_receive(|_sender, _package: TextPackage| async {});
    sender.send("sent before the drop\r\n").await.unwrap();
    // The receiving task alone must not keep the connection open.
    drop(sender);
    assert_eq!(
        timeout(WAIT, received.recv()).await.unwrap().as_deref(),
        Some("sent before the drop")
    );
    assert_eq!(next_reason(&mut reasons).await, CloseReason::RemoteClosed);
    server.shutdown().await;
}

struct InMemoryTransport;

impl Connector for InMemoryTransport {
    async fn connect(
        &self,
        target: &Endpoint,
        previous: Option<Connection>,
    ) -> io::Result<Connection> {
        assert!(previous.is_none());
        let (stream, mut peer) = tokio::io::duplex(128);
        peer.write_all(format!("{}\r\n", target.port()).as_bytes())
            .await?;
        Ok(Connection::new(stream))
    }
}

struct CheckLayer;

impl Connector for CheckLayer {
    async fn connect(&self, _: &Endpoint, previous: Option<Connection>) -> io::Result<Connection> {
        let (stream, local, peer) = previous.expect("transport must run first").into_parts();
        assert!(peer.is_none());
        Ok(Connection::from_parts(
            stream,
            local,
            Some(([127, 0, 0, 1], 42).into()),
        ))
    }
}

#[tokio::test]
async fn custom_transport_opens_each_connection_before_the_layers() {
    let builder = EasyClient::builder(LineFilter::default)
        .connector(CheckLayer)
        .transport(InMemoryTransport);

    let mut first = builder.connect("memory.invalid:1").await.unwrap();
    let mut second = builder.clone().connect("memory.invalid:2").await.unwrap();

    assert_eq!(first.peer_addr(), Some(([127, 0, 0, 1], 42).into()));
    assert_eq!(receive_text(&mut first).await.as_deref(), Some("1"));
    assert_eq!(receive_text(&mut second).await.as_deref(), Some("2"));
}

#[tokio::test]
async fn combining_a_proxy_and_a_transport_fails_before_dialing() {
    struct NeverDial;

    impl Connector for NeverDial {
        async fn connect(&self, _: &Endpoint, _: Option<Connection>) -> io::Result<Connection> {
            panic!("conflicting connectors must not run");
        }
    }

    let builder = EasyClient::builder(LineFilter::default);
    for client in [
        builder.clone().proxy(NeverDial).transport(NeverDial),
        builder.transport(NeverDial).proxy(NeverDial),
    ] {
        let error = client.connect("memory.invalid:1").await.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
}

/// Opens every connection on a stream whose writes never finish, so the client's writer is stuck
/// until the close timeout cancels it.
struct StallConnector;

impl Connector for StallConnector {
    async fn connect(&self, _: &Endpoint, _: Option<Connection>) -> io::Result<Connection> {
        Ok(Connection::new(common::Stall))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_gives_up_when_data_cannot_be_sent() {
    // The connection never accepts the queued data, so `close` can only give up after its
    // timeout. A stalling stream makes this deterministic on every platform, unlike relying on
    // filling the operating system's socket buffers.
    let close_timeout = Duration::from_millis(200);
    let client = EasyClient::builder(LineFilter::default)
        .configure(|options| options.close_timeout = close_timeout)
        .proxy(StallConnector)
        .connect("127.0.0.1:1")
        .await
        .unwrap();
    client.send("stuck forever\r\n").await.unwrap();

    // Every caller waits for the queued data, and all give up once the close timeout has passed.
    let started = Instant::now();
    let close = |sender: ClientSender| async move {
        sender.close().await;
        started.elapsed()
    };
    let (first, second) = timeout(WAIT, async {
        tokio::join!(close(client.sender()), close(client.sender()))
    })
    .await
    .expect("close did not give up");
    assert!(
        first >= close_timeout && second >= close_timeout,
        "{first:?} {second:?}"
    );
    assert!(client.sender().is_closed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receive_ends_after_an_error() {
    let (server, address) = start(echo_lines().on_connected(async |session| {
        let _ = session.send("a line longer than the client allows").await;
    }));
    let mut client = EasyClient::builder(LineFilter::default)
        .configure(|options| options.max_package_length = 8)
        .connect(address)
        .await
        .unwrap();

    let error = timeout(WAIT, client.receive()).await.unwrap().unwrap_err();
    assert!(matches!(error, ReadError::TooLarge { limit: 8 }), "{error}");
    assert!(client.sender().is_closed());
    // The data that caused the error is not decoded again.
    assert!(
        timeout(WAIT, client.receive())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handler_replies_through_its_sender_to_a_greeting() {
    let (server, address) = start(echo_lines().on_connected(async |session| {
        let _ = session.send("welcome\r\n").await;
    }));
    let (packages, mut received) = mpsc::unbounded_channel();

    // The client sends nothing until the server greets it.
    let _sender = connect(address)
        .await
        .start_receive(move |sender, package: TextPackage| {
            let packages = packages.clone();
            async move {
                if package.text == "welcome" {
                    sender.send("thanks\r\n").await.unwrap();
                } else {
                    let _ = packages.send(package.text);
                }
            }
        });
    assert_eq!(
        timeout(WAIT, received.recv()).await.unwrap().unwrap(),
        "thanks"
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_closing_ends_receiving_and_sending() {
    let (server, address) = start(Server::builder(LineFilter::default).on_package(
        async |session, package| {
            if package.text == "quit" {
                session.send("bye\r\n").await?;
                session.close(CloseReason::LocalClosed);
            }
            Ok(())
        },
    ));
    let mut client = connect(address).await;
    let sender = client.sender();

    client.send("quit\r\n").await.unwrap();
    assert_eq!(receive_text(&mut client).await.as_deref(), Some("bye"));
    assert_eq!(receive_text(&mut client).await, None);
    timeout(WAIT, sender.closed()).await.unwrap();
    let error = sender.send("too late\r\n").await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn senders_in_many_tasks_do_not_interleave() {
    let (server, address) = start(echo_lines());
    let mut client = connect(address).await;

    for task in 0..8 {
        let sender = client.sender();
        tokio::spawn(async move {
            for line in 0..100 {
                let text = format!("task{task} line{line} {}\r\n", "x".repeat(100));
                sender.send(text).await.unwrap();
            }
        });
    }
    let mut next_line = [0; 8];
    for _ in 0..8 * 100 {
        let text = receive_text(&mut client).await.unwrap();
        let (task, rest) = text
            .strip_prefix("task")
            .unwrap()
            .split_once(" line")
            .unwrap();
        let (number, padding) = rest.split_once(' ').unwrap();
        let task: usize = task.parse().unwrap();
        assert_eq!(number.parse::<usize>().unwrap(), next_line[task]);
        assert_eq!(padding.len(), 100);
        next_line[task] += 1;
    }

    client.close().await;
    server.shutdown().await;
}

/// A 2-byte big-endian length followed by the body; client and server share this code.
#[derive(Default)]
struct LengthPrefixed;

impl FixedHeaderProtocol for LengthPrefixed {
    type Package = Bytes;
    const HEADER_SIZE: usize = 2;

    fn body_length(&self, header: &[u8]) -> Result<usize, ProtocolError> {
        Ok(u16::from_be_bytes([header[0], header[1]]) as usize)
    }

    fn decode(&mut self, package: Bytes) -> Result<Bytes, ProtocolError> {
        Ok(package.slice(Self::HEADER_SIZE..))
    }
}

struct LengthPrefixedEncoder;

impl PackageEncoder<[u8]> for LengthPrefixedEncoder {
    fn encode(&self, body: &[u8], buf: &mut BytesMut) -> Result<(), ProtocolError> {
        let length = u16::try_from(body.len()).map_err(|_| ProtocolError::new("body too long"))?;
        buf.put_u16(length);
        buf.put_slice(body);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_and_server_share_protocol_code() {
    let (server, address) = start(
        Server::builder(FixedHeaderFilter::<LengthPrefixed>::default).on_package(
            async |session, body: Bytes| {
                let mut reversed = body.to_vec();
                reversed.reverse();
                session
                    .send_package(&LengthPrefixedEncoder, &reversed[..])
                    .await
            },
        ),
    );
    let mut client = EasyClient::builder(FixedHeaderFilter::<LengthPrefixed>::default)
        .connect(address)
        .await
        .unwrap();

    client
        .send_package(&LengthPrefixedEncoder, &b"abc"[..])
        .await
        .unwrap();
    let reply = timeout(WAIT, client.receive()).await.unwrap().unwrap();
    assert_eq!(reply.as_deref(), Some(&b"cba"[..]));

    client.close().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_closed_notifies_tasks_spawned_for_the_session() {
    let (done, mut finished) = mpsc::unbounded_channel();
    let (server, address) = start(Server::builder(LineFilter::default).on_package(
        move |session, _package| {
            let done = done.clone();
            async move {
                tokio::spawn(async move {
                    session.closed().await;
                    let _ = done.send(session.id());
                });
                Ok(())
            }
        },
    ));
    let client = connect(address).await;
    client.send("start\r\n").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    client.close().await;
    timeout(WAIT, finished.recv())
        .await
        .expect("the spawned task was not told that the session closed");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connecting_fails_for_closed_ports_and_bad_endpoints() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let error = EasyClient::builder(LineFilter::default)
        .connect(address)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);

    let error = EasyClient::builder(LineFilter::default)
        .connect("missing-port")
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
}

/// Reads from one half of a pipe and never finishes a write, so that closing takes the whole
/// close timeout.
struct LateGoodbye(std::sync::Mutex<Option<tokio::io::ReadHalf<tokio::io::DuplexStream>>>);

impl Connector for LateGoodbye {
    async fn connect(&self, _: &Endpoint, _: Option<Connection>) -> io::Result<Connection> {
        let reader = self.0.lock().unwrap().take().unwrap();
        Ok(Connection::new(tokio::io::join(reader, common::Stall)))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn packages_arriving_while_closing_still_reach_the_handler() {
    let (mut peer, client_side) = tokio::io::duplex(1024);
    let (reader, _writer) = tokio::io::split(client_side);
    let (lines, mut received) = mpsc::unbounded_channel();
    let sender = EasyClient::builder(LineFilter::default)
        .proxy(LateGoodbye(std::sync::Mutex::new(Some(reader))))
        .configure(|options| options.close_timeout = Duration::from_millis(300))
        .connect("127.0.0.1:1")
        .await
        .unwrap()
        .start_receive(move |_sender, package: TextPackage| {
            let lines = lines.clone();
            async move {
                let _ = lines.send(package.text);
            }
        });
    // The writer never finishes this, so closing lasts the close timeout.
    sender.send("QUIT\r\n").await.unwrap();
    let closing = tokio::spawn({
        let sender = sender.clone();
        async move { sender.close().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    // The goodbye arrives while the connection is closing: it is still handled.
    peer.write_all(b"BYE\r\n").await.unwrap();
    assert_eq!(
        timeout(WAIT, received.recv()).await.unwrap().as_deref(),
        Some("BYE")
    );
    timeout(WAIT, closing).await.unwrap().unwrap();
    assert!(sender.is_closed());
}

#[tokio::test]
async fn both_ends_dispatch_the_final_package_before_remote_close() {
    struct Tail;

    impl PipelineFilter for Tail {
        type Package = Bytes;

        fn filter(
            &mut self,
            _: &mut BytesMut,
        ) -> Result<Option<Bytes>, supersocket::ProtocolError> {
            Ok(None)
        }

        fn filter_eof(
            &mut self,
            buf: &mut BytesMut,
        ) -> Result<Option<Bytes>, supersocket::ProtocolError> {
            Ok((!buf.is_empty()).then(|| buf.split().freeze()))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = EasyClient::builder(|| Tail)
        .connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    peer.write_all(b"last").await.unwrap();
    peer.shutdown().await.unwrap();
    assert_eq!(
        timeout(WAIT, client.receive())
            .await
            .unwrap()
            .unwrap()
            .as_deref(),
        Some(b"last".as_slice())
    );
    assert!(client.receive().await.unwrap().is_none());

    for handshake in [false, true] {
        let mut builder = Server::builder(|| Tail).on_package(async |session, bytes| {
            session.complete_handshake();
            session.send(bytes).await?;
            Ok(())
        });
        if handshake {
            builder = builder.require_handshake();
        }
        let server = builder.build().unwrap();
        server.start().unwrap();
        let (mut peer, stream) = tokio::io::duplex(128);
        server
            .serve_connection(stream, supersocket::ConnectionInfo::default())
            .unwrap();
        peer.write_all(b"final").await.unwrap();
        peer.shutdown().await.unwrap();
        let mut reply = Vec::new();
        timeout(
            WAIT,
            tokio::io::AsyncReadExt::read_to_end(&mut peer, &mut reply),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(reply, b"final");
        server.shutdown().await;
    }
}

struct OpenReadBrokenWrite;

impl Connector for OpenReadBrokenWrite {
    async fn connect(&self, _: &Endpoint, _: Option<Connection>) -> io::Result<Connection> {
        Ok(Connection::new(tokio::io::join(
            common::Stall,
            WriteFailure::BrokenPipe,
        )))
    }
}

#[derive(Default)]
struct FailGate {
    fail_now: bool,
    waker: Option<std::task::Waker>,
}

struct FailOnCloseWrite {
    gate: std::sync::Arc<std::sync::Mutex<FailGate>>,
    parked: Option<tokio::sync::oneshot::Sender<()>>,
}

impl AsyncWrite for FailOnCloseWrite {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        _: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut gate = self.gate.lock().unwrap();
        if gate.fail_now {
            return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
        }

        gate.waker = Some(cx.waker().clone());
        drop(gate);
        if let Some(parked) = self.parked.take() {
            let _ = parked.send(());
        }

        Poll::Pending
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

struct FailOnCloseConnector {
    gate: std::sync::Arc<std::sync::Mutex<FailGate>>,
    parked: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl Connector for FailOnCloseConnector {
    async fn connect(&self, _: &Endpoint, _: Option<Connection>) -> io::Result<Connection> {
        Ok(Connection::new(tokio::io::join(
            common::Stall,
            FailOnCloseWrite {
                gate: self.gate.clone(),
                parked: self.parked.lock().unwrap().take(),
            },
        )))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_reason_reports_queued_writer_errors_in_pull_and_background_modes() {
    let mut client = EasyClient::builder(LineFilter::default)
        .transport(OpenReadBrokenWrite)
        .connect("127.0.0.1:1")
        .await
        .unwrap();
    let sender = client.sender();

    assert_eq!(client.close_reason(), None);
    client.send("queued\r\n").await.unwrap();
    timeout(WAIT, sender.closed()).await.unwrap();
    assert!(
        timeout(WAIT, client.receive())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );

    let pull_reason = client.close_reason().expect("missing pull close reason");
    assert!(pull_reason.is_error());
    assert!(
        matches!(
            &pull_reason,
            ClientCloseReason::WriteError(error) if error.kind() == io::ErrorKind::BrokenPipe
        ),
        "{pull_reason:?}"
    );
    assert_eq!(sender.close_reason(), Some(pull_reason));

    let bg_sender = EasyClient::builder(LineFilter::default)
        .transport(OpenReadBrokenWrite)
        .connect("127.0.0.1:1")
        .await
        .unwrap()
        .start_receive(|_, _| async {});
    bg_sender.send("queued\r\n").await.unwrap();
    timeout(WAIT, bg_sender.closed()).await.unwrap();
    assert!(matches!(
        bg_sender.close_reason(),
        Some(ClientCloseReason::WriteError(error)) if error.kind() == io::ErrorKind::BrokenPipe
    ));

    let gate = std::sync::Arc::new(std::sync::Mutex::new(FailGate::default()));
    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel();
    let mut draining = EasyClient::builder(LineFilter::default)
        .transport(FailOnCloseConnector {
            gate: gate.clone(),
            parked: std::sync::Mutex::new(Some(parked_tx)),
        })
        .connect("127.0.0.1:1")
        .await
        .unwrap();
    let draining_sender = draining.sender();
    draining.send("must drain\r\n").await.unwrap();
    timeout(WAIT, parked_rx).await.unwrap().unwrap();

    draining_sender.start_close();
    assert_eq!(draining_sender.close_reason(), None);
    {
        let mut locked = gate.lock().unwrap();
        locked.fail_now = true;
        if let Some(waker) = locked.waker.take() {
            waker.wake();
        }
    }

    timeout(WAIT, draining_sender.closed()).await.unwrap();
    assert!(draining.receive().await.unwrap().is_none());
    assert!(matches!(
        draining_sender.close_reason(),
        Some(ClientCloseReason::WriteError(error)) if error.kind() == io::ErrorKind::ConnectionReset
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_reason_reports_send_and_close_timeouts_in_pull_and_background_modes() {
    let mut pull = EasyClient::builder(LineFilter::default)
        .transport(StallConnector)
        .configure(|options| options.send_timeout = Some(Duration::from_millis(60)))
        .connect("127.0.0.1:1")
        .await
        .unwrap();
    let pull_sender = pull.sender();
    pull.send("stalled\r\n").await.unwrap();

    assert!(
        timeout(WAIT, pull.receive())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    assert_eq!(pull.close_reason(), Some(ClientCloseReason::SendTimeout));
    assert_eq!(
        pull_sender.close_reason(),
        Some(ClientCloseReason::SendTimeout)
    );
    assert!(ClientCloseReason::SendTimeout.is_error());

    let bg_sender = EasyClient::builder(LineFilter::default)
        .transport(StallConnector)
        .configure(|options| options.send_timeout = Some(Duration::from_millis(60)))
        .connect("127.0.0.1:1")
        .await
        .unwrap()
        .start_receive(|_, _| async {});
    bg_sender.send("stalled\r\n").await.unwrap();
    timeout(WAIT, bg_sender.closed()).await.unwrap();
    assert_eq!(
        bg_sender.close_reason(),
        Some(ClientCloseReason::SendTimeout)
    );

    let close_stalled = EasyClient::builder(LineFilter::default)
        .transport(StallConnector)
        .configure(|options| options.close_timeout = Duration::from_millis(60))
        .connect("127.0.0.1:1")
        .await
        .unwrap();
    let close_sender = close_stalled.sender();
    close_stalled.send("stuck on close\r\n").await.unwrap();
    timeout(WAIT, close_sender.close()).await.unwrap();
    assert_eq!(
        close_sender.close_reason(),
        Some(ClientCloseReason::CloseTimeout)
    );
}

struct ReadIoFailure;

impl AsyncRead for ReadIoFailure {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
    }
}

impl Connector for ReadIoFailure {
    async fn connect(&self, _: &Endpoint, _: Option<Connection>) -> io::Result<Connection> {
        Ok(Connection::new(tokio::io::join(
            ReadIoFailure,
            tokio::io::sink(),
        )))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_reason_reports_protocol_and_receive_failures_in_pull_and_background_modes() {
    let (bad_utf8_server, bad_utf8_addr) = start(
        Server::builder(LineFilter::default).on_connected(async |session| {
            let _ = session.send(&b"bad \xff\r\n"[..]).await;
        }),
    );
    let mut pull_proto = connect(bad_utf8_addr).await;
    let err = timeout(WAIT, pull_proto.receive())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(err, ReadError::Protocol(_)), "{err}");
    assert!(matches!(
        pull_proto.close_reason(),
        Some(ClientCloseReason::ProtocolError(_))
    ));

    let bg_proto = connect(bad_utf8_addr).await.start_receive(|_, _| async {});
    timeout(WAIT, bg_proto.closed()).await.unwrap();
    assert!(matches!(
        bg_proto.close_reason(),
        Some(ClientCloseReason::ProtocolError(_))
    ));
    bad_utf8_server.shutdown().await;

    let (oversized_server, oversized_addr) = start(
        Server::builder(LineFilter::default).on_connected(async |session| {
            let _ = session.send("0123456789\r\n").await;
        }),
    );
    let mut pull_large = EasyClient::builder(LineFilter::default)
        .configure(|options| options.max_package_length = 8)
        .connect(oversized_addr)
        .await
        .unwrap();
    assert!(matches!(
        timeout(WAIT, pull_large.receive()).await.unwrap(),
        Err(ReadError::TooLarge { limit: 8 })
    ));
    assert_eq!(
        pull_large.close_reason(),
        Some(ClientCloseReason::PackageTooLarge { limit: 8 })
    );

    let bg_large = EasyClient::builder(LineFilter::default)
        .configure(|options| options.max_package_length = 8)
        .connect(oversized_addr)
        .await
        .unwrap()
        .start_receive(|_, _| async {});
    timeout(WAIT, bg_large.closed()).await.unwrap();
    assert_eq!(
        bg_large.close_reason(),
        Some(ClientCloseReason::PackageTooLarge { limit: 8 })
    );
    oversized_server.shutdown().await;

    let mut pull_io = EasyClient::builder(LineFilter::default)
        .transport(ReadIoFailure)
        .connect("127.0.0.1:1")
        .await
        .unwrap();
    let io_err = pull_io.receive().await.unwrap_err();
    assert!(matches!(
        io_err,
        ReadError::Io(ref error) if error.kind() == io::ErrorKind::ConnectionReset
    ));
    assert!(matches!(
        pull_io.close_reason(),
        Some(ClientCloseReason::ReadError(error)) if error.kind() == io::ErrorKind::ConnectionReset
    ));

    let bg_io = EasyClient::builder(LineFilter::default)
        .transport(ReadIoFailure)
        .connect("127.0.0.1:1")
        .await
        .unwrap()
        .start_receive(|_, _| async {});
    timeout(WAIT, bg_io.closed()).await.unwrap();
    assert!(matches!(
        bg_io.close_reason(),
        Some(ClientCloseReason::ReadError(error)) if error.kind() == io::ErrorKind::ConnectionReset
    ));

    let bg_panic = EasyClient::builder(LineFilter::default)
        .transport(ReadPanic)
        .connect("127.0.0.1:1")
        .await
        .unwrap()
        .start_receive(|_, _| async {});
    timeout(WAIT, bg_panic.closed()).await.unwrap();
    assert!(matches!(
        bg_panic.close_reason(),
        Some(ClientCloseReason::Panicked(ref msg)) if msg.contains("custom stream read panicked")
    ));

    let writer_panic = EasyClient::builder(LineFilter::default)
        .transport(WriteFailure::Panic)
        .connect("127.0.0.1:1")
        .await
        .unwrap();
    let writer_panic_sender = writer_panic.sender();
    writer_panic_sender.send("boom\r\n").await.unwrap();
    timeout(WAIT, writer_panic_sender.closed()).await.unwrap();
    assert!(matches!(
        writer_panic_sender.close_reason(),
        Some(ClientCloseReason::Panicked(ref msg)) if msg.contains("custom stream write panicked")
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_reason_distinguishes_eof_from_local_close_in_pull_and_background_modes() {
    let (server, address) = start(Server::builder(LineFilter::default).on_package(
        async |session, package| {
            if package.text == "quit" {
                session.send("bye\r\n").await?;
                session.close(CloseReason::LocalClosed);
            } else {
                session.send(format!("{}\r\n", package.text)).await?;
            }
            Ok(())
        },
    ));

    let mut pull_eof = connect(address).await;
    let pull_eof_sender = pull_eof.sender();
    pull_eof.send("quit\r\n").await.unwrap();
    assert_eq!(receive_text(&mut pull_eof).await.as_deref(), Some("bye"));
    assert_eq!(pull_eof.close_reason(), None);
    assert_eq!(receive_text(&mut pull_eof).await, None);
    assert_eq!(pull_eof.close_reason(), Some(ClientCloseReason::Eof));
    assert_eq!(pull_eof_sender.close_reason(), Some(ClientCloseReason::Eof));
    assert!(!ClientCloseReason::Eof.is_error());

    let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
    let bg_eof = connect(address)
        .await
        .start_receive(move |_, package: TextPackage| {
            let seen_tx = seen_tx.clone();
            async move {
                let _ = seen_tx.send(package.text);
            }
        });
    bg_eof.send("quit\r\n").await.unwrap();
    assert_eq!(
        timeout(WAIT, seen_rx.recv()).await.unwrap().as_deref(),
        Some("bye")
    );
    timeout(WAIT, bg_eof.closed()).await.unwrap();
    assert_eq!(bg_eof.close_reason(), Some(ClientCloseReason::Eof));

    let mut pull_local = connect(address).await;
    let pull_local_sender = pull_local.sender();
    pull_local.send("ping\r\n").await.unwrap();
    assert_eq!(receive_text(&mut pull_local).await.as_deref(), Some("ping"));
    tokio::spawn({
        let closer = pull_local_sender.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            closer.close().await;
        }
    });
    assert_eq!(receive_text(&mut pull_local).await, None);
    assert_eq!(
        pull_local.close_reason(),
        Some(ClientCloseReason::LocalClosed)
    );
    assert_eq!(
        pull_local_sender.close_reason(),
        Some(ClientCloseReason::LocalClosed)
    );
    assert!(!ClientCloseReason::LocalClosed.is_error());

    let bg_local = connect(address)
        .await
        .start_receive(|_, _: TextPackage| async {});
    bg_local.send("ping\r\n").await.unwrap();
    bg_local.close().await;
    assert_eq!(
        bg_local.close_reason(),
        Some(ClientCloseReason::LocalClosed)
    );

    server.shutdown().await;
}

struct OutboundCommand {
    verb: &'static str,
    arg: usize,
}

struct CountingCommandEncoder(std::sync::atomic::AtomicUsize);

impl PackageEncoder<OutboundCommand> for CountingCommandEncoder {
    fn encode(&self, cmd: &OutboundCommand, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        if cmd.verb == "INVALID" {
            return Err(ProtocolError::new("invalid verb"));
        }

        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        buf.extend_from_slice(format!("{} {}\r\n", cmd.verb, cmd.arg).as_bytes());
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typed_sender_shares_encoder_across_tasks_and_supports_distinct_outbound_types() {
    let (server, address) = start(echo_lines());
    let mut client = connect(address).await;
    let counter = std::sync::Arc::new(CountingCommandEncoder(std::sync::atomic::AtomicUsize::new(
        0,
    )));
    let shared_dyn: std::sync::Arc<dyn PackageEncoder<OutboundCommand>> = counter.clone();
    let typed: TypedClientSender<OutboundCommand> = client.typed_sender_shared(shared_dyn);

    assert_eq!(
        typed
            .try_send(&OutboundCommand {
                verb: "INVALID",
                arg: 0,
            })
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    let mut tasks = Vec::new();
    for worker in 0..4 {
        let sender = typed.clone();
        tasks.push(tokio::spawn(async move {
            for step in 0..10 {
                sender
                    .send(&OutboundCommand {
                        verb: "STEP",
                        arg: worker * 100 + step,
                    })
                    .await
                    .unwrap();
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    let mut received = Vec::new();
    for _ in 0..40 {
        received.push(receive_text(&mut client).await.unwrap());
    }
    received.sort();
    assert_eq!(received.len(), 40);
    assert_eq!(counter.0.load(std::sync::atomic::Ordering::SeqCst), 40);

    // Reconnect and reuse the shared encoder handle from TypedClientSender, and bind an unsized
    // `[u8]` encoder without needing turbofish or `&b"..."[..]`.
    let mut second = connect(address).await;
    let reused = second.sender().typed_sender_shared(typed.shared_encoder());
    reused
        .send(&OutboundCommand {
            verb: "REUSED",
            arg: 7,
        })
        .await
        .unwrap();
    assert_eq!(receive_text(&mut second).await.as_deref(), Some("REUSED 7"));
    assert_eq!(counter.0.load(std::sync::atomic::Ordering::SeqCst), 41);

    let stalled = EasyClient::builder(FixedHeaderFilter::<LengthPrefixed>::default)
        .transport(StallConnector)
        .configure(|options| options.send_buffer_limit = 4)
        .connect("127.0.0.1:1")
        .await
        .unwrap();
    let bytes_sender = stalled.typed_sender(LengthPrefixedEncoder);
    bytes_sender.try_send(b"abcd").unwrap();
    assert_eq!(
        bytes_sender.try_send(b"ef").unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    client.close().await;
    second.close().await;
    server.shutdown().await;
}

struct LinePackageEncoder;

impl PackageEncoder<str> for LinePackageEncoder {
    fn encode(&self, text: &str, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        buf.extend_from_slice(text.as_bytes());
        buf.extend_from_slice(b"\r\n");
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn udp_client_sends_uncoalesced_datagrams_and_exposes_endpoints() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();

    let mut client = UdpClient::builder(LineFilter::default)
        .local_addr("127.0.0.1:0".parse().unwrap())
        .connect(server_addr)
        .await
        .unwrap();
    let local_addr = client.local_addr();
    assert_eq!(client.peer_addr(), server_addr);
    assert_eq!(client.remote_endpoint().port(), server_addr.port());
    assert!(local_addr.is_ipv4());

    let typed = client.typed_sender(LinePackageEncoder);
    typed.send("alpha").await.unwrap();
    typed.try_send("beta").unwrap();
    client.send("gamma\r\n").await.unwrap();

    let mut buf = [0u8; 128];
    for expected in [&b"alpha\r\n"[..], &b"beta\r\n"[..], &b"gamma\r\n"[..]] {
        let (n, from) = timeout(WAIT, server.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(from, local_addr);
        assert_eq!(
            &buf[..n],
            expected,
            "outbound UDP sends must never coalesce"
        );
    }

    // A datagram sent from an unrelated third socket must not be accepted by the connected client.
    let intruder = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let _ = intruder.send_to(b"spoofed\r\n", local_addr).await;
    server.send_to(b"authentic\r\n", local_addr).await.unwrap();
    let reply = timeout(WAIT, client.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reply.text, "authentic");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn udp_client_decodes_framed_and_raw_datagrams_without_cross_datagram_coalescing() {
    let line_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut line_client = UdpClient::builder(LineFilter::default)
        .connect(line_peer.local_addr().unwrap())
        .await
        .unwrap();
    let line_local = line_client.local_addr();

    // Two complete framed packages inside a single datagram are yielded in order.
    line_peer
        .send_to(b"one\r\ntwo\r\n", line_local)
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, line_client.receive())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .text,
        "one"
    );
    assert_eq!(
        timeout(WAIT, line_client.receive())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .text,
        "two"
    );

    // An incomplete datagram fails and resets filter state without coalescing into the next one.
    line_peer.send_to(b"incomplete", line_local).await.unwrap();
    assert!(matches!(
        timeout(WAIT, line_client.receive()).await.unwrap(),
        Err(ReadError::Protocol(_))
    ));
    line_peer.send_to(b"clean\r\n", line_local).await.unwrap();
    assert_eq!(
        timeout(WAIT, line_client.receive())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .text,
        "clean"
    );

    // FixedHeaderFilter state is also reset after a truncated datagram.
    let bin_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut bin_client = UdpClient::builder(FixedHeaderFilter::<LengthPrefixed>::default)
        .connect(bin_peer.local_addr().unwrap())
        .await
        .unwrap();
    let bin_local = bin_client.local_addr();
    bin_client
        .send_package(&LengthPrefixedEncoder, b"xyz")
        .await
        .unwrap();
    let mut wire = [0u8; 16];
    let (n, _) = timeout(WAIT, bin_peer.recv_from(&mut wire))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&wire[..n], b"\x00\x03xyz");

    bin_peer.send_to(b"\x00\x10short", bin_local).await.unwrap();
    assert!(matches!(
        timeout(WAIT, bin_client.receive()).await.unwrap(),
        Err(ReadError::Protocol(_))
    ));
    bin_peer.send_to(b"\x00\x02ok", bin_local).await.unwrap();
    assert_eq!(
        timeout(WAIT, bin_client.receive())
            .await
            .unwrap()
            .unwrap()
            .as_deref(),
        Some(&b"ok"[..])
    );

    // Raw datagram filter preserves exact datagram boundaries, including empty datagrams.
    let raw_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut raw_client = UdpClient::builder(DatagramFilter::default)
        .connect(raw_peer.local_addr().unwrap())
        .await
        .unwrap();
    let raw_local = raw_client.local_addr();
    raw_peer.send_to(b"", raw_local).await.unwrap();
    raw_peer.send_to(b"payload", raw_local).await.unwrap();
    assert_eq!(
        timeout(WAIT, raw_client.receive())
            .await
            .unwrap()
            .unwrap()
            .as_deref(),
        Some(&b""[..])
    );
    assert_eq!(
        timeout(WAIT, raw_client.receive())
            .await
            .unwrap()
            .unwrap()
            .as_deref(),
        Some(&b"payload"[..])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn udp_client_enforces_send_and_receive_size_limits_without_silent_truncation() {
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = UdpClient::builder(LineFilter::default)
        .configure(|options| {
            options.max_send_size = 8;
            options.max_datagram_size = 8;
        })
        .connect(peer.local_addr().unwrap())
        .await
        .unwrap();
    let local_addr = client.local_addr();

    assert_eq!(
        client.send("1234567\r\n").await.unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        client.try_send("1234567\r\n").unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        client
            .send_package(&LinePackageEncoder, "1234567")
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    client.send("123456\r\n").await.unwrap();
    let mut buf = [0u8; 32];
    let (n, _) = timeout(WAIT, peer.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&buf[..n], b"123456\r\n");

    // Exact 8-byte datagram succeeds; 9-byte and 32-byte datagrams fail with TooLarge { limit: 8 }.
    peer.send_to(b"abcdef\r\n", local_addr).await.unwrap();
    assert_eq!(
        timeout(WAIT, client.receive())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .text,
        "abcdef"
    );

    peer.send_to(b"abcdefg\r\n", local_addr).await.unwrap();
    assert!(matches!(
        timeout(WAIT, client.receive()).await.unwrap(),
        Err(ReadError::TooLarge { limit: 8 })
    ));

    peer.send_to(&[b'x'; 32], local_addr).await.unwrap();
    assert!(matches!(
        timeout(WAIT, client.receive()).await.unwrap(),
        Err(ReadError::TooLarge { limit: 8 })
    ));

    peer.send_to(b"ok\r\n", local_addr).await.unwrap();
    assert_eq!(
        timeout(WAIT, client.receive())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .text,
        "ok"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn udp_client_receive_is_cancel_safe_and_wakes_on_local_close() {
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = UdpClient::builder(LineFilter::default)
        .connect(peer.local_addr().unwrap())
        .await
        .unwrap();
    let local_addr = client.local_addr();
    let sender = client.sender();

    assert!(
        timeout(Duration::from_millis(30), client.receive())
            .await
            .is_err()
    );
    peer.send_to(b"after-cancel\r\n", local_addr).await.unwrap();
    assert_eq!(
        timeout(WAIT, client.receive())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .text,
        "after-cancel"
    );

    tokio::spawn({
        let closer = sender.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            closer.close();
        }
    });
    assert!(
        timeout(WAIT, client.receive())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    assert!(client.is_closed());
    timeout(WAIT, sender.closed()).await.unwrap();
    assert_eq!(
        sender.send("late\r\n").await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        sender.try_send("late\r\n").unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[tokio::test]
async fn udp_client_recovers_from_filter_errors_and_rejects_expanding_decoders() {
    struct Switch;
    impl PipelineFilter for Switch {
        type Package = Bytes;
        fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<Bytes>, ProtocolError> {
            match buf.first() {
                Some(b'!') => Err(ProtocolError::new("bad header")),
                Some(b'+') => {
                    buf.put_u8(0);
                    Ok(Some(Bytes::new()))
                }
                _ => Ok(None),
            }
        }
        fn next_filter(&mut self) -> Option<supersocket::BoxFilter<Bytes>> {
            Some(Box::new(DatagramFilter))
        }
    }
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = UdpClient::builder(|| Switch)
        .connect(peer.local_addr().unwrap())
        .await
        .unwrap();
    for bad in [b"!", b"+"] {
        peer.send_to(bad, client.local_addr()).await.unwrap();
        assert!(matches!(
            timeout(WAIT, client.receive()).await.unwrap(),
            Err(ReadError::Protocol(_))
        ));
    }
    peer.send_to(b"payload", client.local_addr()).await.unwrap();
    assert_eq!(
        timeout(WAIT, client.receive())
            .await
            .unwrap()
            .unwrap()
            .as_deref(),
        Some(&b"payload"[..])
    );
}

#[tokio::test]
async fn udp_shared_senders_keep_options_and_close_as_one() {
    use std::sync::Arc;
    use supersocket::client::UdpClientOptions;
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = peer.local_addr().unwrap();
    let builder = UdpClient::builder(DatagramFilter::default).options(UdpClientOptions {
        send_timeout: Some(WAIT),
        max_send_size: 6,
        ..Default::default()
    });
    assert!(format!("{builder:?}").contains("max_send_size"));
    let err = builder
        .clone()
        .local_addr("[::1]:0".parse().unwrap())
        .connect(addr)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
    let mut client = builder.connect(addr).await.unwrap();
    let encoder: Arc<dyn PackageEncoder<str>> = Arc::new(LinePackageEncoder);
    let writer = client.typed_sender_shared(encoder.clone());
    assert!(Arc::ptr_eq(&writer.shared_encoder(), &encoder));
    assert_eq!(writer.peer_addr(), addr);
    assert_eq!(writer.local_addr(), client.local_addr());
    assert_eq!(writer.remote_endpoint().port(), addr.port());
    assert!(!writer.is_closed());
    assert_eq!(
        writer.clone().into_untyped().local_addr(),
        writer.untyped().local_addr()
    );
    assert_eq!(
        writer.try_send("12345").unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    client
        .send_with::<io::Error>(|buf| {
            buf.put_u8(1);
            Ok(())
        })
        .await
        .unwrap();
    client.try_send_package(&LinePackageEncoder, "abc").unwrap();
    client
        .try_send_with::<io::Error>(|buf| {
            buf.put_u8(3);
            Ok(())
        })
        .unwrap();
    let mut buf = [0u8; 16];
    for bytes in [&b"\x01"[..], b"abc\r\n", b"\x03"] {
        let (n, _) = timeout(WAIT, peer.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], bytes);
    }
    writer.close();
    timeout(WAIT, client.closed()).await.unwrap();
    client.close();
    timeout(WAIT, writer.closed()).await.unwrap();
    assert!(client.receive().await.unwrap().is_none());
    assert_eq!(
        client
            .try_send_with::<io::Error>(|_| panic!())
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        client
            .send_with::<io::Error>(|_| panic!())
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[tokio::test]
async fn typed_and_raw_senders_observe_the_same_shutdown_and_final_message() {
    use tokio::io::AsyncReadExt;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = EasyClient::builder(LineFilter::default)
        .connect(addr)
        .await
        .unwrap();
    let (mut peer, remote) = listener.accept().await.unwrap();
    let typed = client.typed_sender(LinePackageEncoder);
    assert_eq!(typed.peer_addr(), Some(addr));
    assert_eq!(typed.local_addr(), Some(remote));
    assert!(!client.is_closed());
    typed
        .untyped()
        .try_send_package(&LinePackageEncoder, "first")
        .unwrap();
    typed.send_last("last").unwrap();
    typed.start_close();
    client.start_close();
    timeout(WAIT, client.closed()).await.unwrap();
    timeout(WAIT, typed.closed()).await.unwrap();
    let mut messages = Vec::new();
    timeout(WAIT, peer.read_to_end(&mut messages))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(messages, b"first\r\nlast\r\n");
    assert!(typed.is_closed());
    assert_eq!(
        typed.send_last("extra").unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(typed.into_untyped().close_reason(), client.close_reason());
}

#[test]
fn close_reason_diagnostics_keep_the_failure_kind_and_details() {
    use ClientCloseReason::*;
    let fault = std::sync::Arc::new(io::Error::other("peer fault"));
    let cases = [
        (ReadError(fault.clone()), "read error: peer fault"),
        (WriteError(fault), "write error: peer fault"),
        (SendTimeout, "send timeout"),
        (CloseTimeout, "close timeout"),
        (PackageTooLarge { limit: 42 }, "42 bytes"),
        (Panicked("test".into()), "panicked: test"),
        (
            ProtocolError(supersocket::ProtocolError::new("bad tag")),
            "bad tag",
        ),
    ];
    for (reason, detail) in cases {
        assert!(reason.is_error());
        assert_eq!(reason.clone(), reason);
        assert_ne!(reason, Eof);
        assert!(reason.to_string().contains(detail));
    }
    assert_eq!(LocalClosed.to_string(), "local closed");
    assert_eq!(Eof.to_string(), "eof");
}

#[tokio::test]
async fn a_failed_cleanup_must_not_replace_the_original_send_timeout() {
    let client = EasyClient::builder(LineFilter::default)
        .transport(WriteFailure::StalledWithFailedShutdown)
        .configure(|options| options.send_timeout = Some(Duration::from_millis(20)))
        .connect("127.0.0.1:1")
        .await
        .unwrap();
    client.send("queued").await.unwrap();
    timeout(WAIT, client.closed()).await.unwrap();
    assert_eq!(client.close_reason(), Some(ClientCloseReason::SendTimeout));
}

#[tokio::test]
async fn sealed_queue_rejects_a_typed_goodbye_before_running_the_encoder() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let client = EasyClient::builder(LineFilter::default)
        .transport(StallConnector)
        .connect("127.0.0.1:1")
        .await
        .unwrap();
    let encoder = Arc::new(CountingCommandEncoder(AtomicUsize::new(0)));
    let typed = client.typed_sender_shared(encoder.clone());
    let goodbye = OutboundCommand {
        verb: "END",
        arg: 1,
    };
    typed.send_last(&goodbye).unwrap();
    assert_eq!(
        typed.send_last(&goodbye).unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(encoder.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn udp_reset_panics_are_reported_and_the_rest_of_the_datagram_is_lost() {
    struct Reset(bool);
    impl PipelineFilter for Reset {
        type Package = u8;
        fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<u8>, ProtocolError> {
            Ok((!buf.is_empty()).then(|| buf.split_to(1)[0]))
        }
        fn reset(&mut self) {
            if std::mem::take(&mut self.0) {
                panic!("reset failed")
            }
        }
    }
    let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut client = UdpClient::builder(|| Reset(true))
        .connect(peer.local_addr().unwrap())
        .await
        .unwrap();
    peer.send_to(b"12", client.local_addr()).await.unwrap();
    let failure = timeout(WAIT, client.receive()).await.unwrap();
    assert!(matches!(failure, Err(ReadError::FilterPanicked(_))));
    peer.send_to(b"3", client.local_addr()).await.unwrap();
    assert_eq!(
        timeout(WAIT, client.receive()).await.unwrap().unwrap(),
        Some(b'3')
    );
}
