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
    client::{Connection, Connector, Endpoint, ReadError},
    prelude::*,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpListener,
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
    Panic,
}

impl AsyncWrite for WriteFailure {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, _: &[u8]) -> Poll<io::Result<usize>> {
        match *self {
            Self::BrokenPipe => Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
            Self::Panic => panic!("custom stream write panicked"),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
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
