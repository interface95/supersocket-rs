//! Behavior tests of the server.

mod common;

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use common::{Client, WAIT, next_reason, start, track_close_reasons};
use supersocket::{
    BeginEndMarkFilter, BoxError, BoxFilter, ConnectionInfo, FixedHeaderFilter,
    FixedHeaderProtocol, PackageHandler, PackageHandling, PipelineFilterExt, ServerBuilder,
    ServerInfo, ServerStatus, SessionStatus,
    bytes::{Buf, BufMut, Bytes, BytesMut},
    prelude::*,
    send_fmt,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

fn echo_lines() -> ServerBuilder<TextPackage> {
    Server::builder(LineFilter::default).on_package(async |session, package| {
        session.send(format!("{}\r\n", package.text)).await?;
        Ok(())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn echo_handles_merged_and_split_lines() {
    let (server, address) = start(echo_lines());
    let mut client = Client::connect(address).await;

    client.send(b"hello\r\nworld\r\n").await;
    assert_eq!(client.line().await, "hello");
    assert_eq!(client.line().await, "world");

    // The terminator is split across two writes.
    for part in [&b"split\r"[..], b"\nnext", b" line\r\n"] {
        client.send(part).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(client.line().await, "split");
    assert_eq!(client.line().await, "next line");

    server.shutdown().await;
}

struct Add;

impl AsyncCommand<CommandPackage> for Add {
    fn key(&self) -> String {
        "ADD".into()
    }

    async fn execute(&self, session: &Session, package: CommandPackage) -> HandlerResult {
        let sum = package
            .args()
            .map(|arg| arg.parse::<i64>())
            .sum::<Result<i64, _>>()?;
        session.send(format!("{sum}\r\n")).await?;
        Ok(())
    }
}

#[derive(Default)]
struct HitCounter(AtomicUsize);

struct Hit;

impl AsyncCommand<CommandPackage> for Hit {
    fn key(&self) -> String {
        "HIT".into()
    }

    async fn execute(&self, session: &Session, _package: CommandPackage) -> HandlerResult {
        let counter = session
            .server()
            .service::<HitCounter>()
            .ok_or("HitCounter is not registered")?;
        let hits = counter.0.fetch_add(1, Ordering::SeqCst) + 1;
        session.send(format!("{hits}\r\n")).await?;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_dispatch_by_key_and_survive_errors() {
    let (server, address) = start(
        Server::builder(CommandLineFilter::default)
            .service(HitCounter::default())
            .commands(|commands| {
                commands.add(Add).add(Hit);
                commands.on_unknown(async |session, package| {
                    session
                        .send(format!("unknown: {}\r\n", package.key))
                        .await?;
                    Ok(())
                });
            }),
    );
    let mut client = Client::connect(address).await;

    client.send(b"ADD 1 2 3\r\n").await;
    assert_eq!(client.line().await, "6");
    client.send(b"HIT\r\nHIT\r\n").await;
    assert_eq!(client.line().await, "1");
    assert_eq!(client.line().await, "2");
    client.send(b"FOO bar\r\n").await;
    assert_eq!(client.line().await, "unknown: FOO");

    // A failing command is logged and the session goes on.
    client.send(b"ADD 1 x\r\nADD 40 2\r\n").await;
    assert_eq!(client.line().await, "42");

    server.shutdown().await;
}

#[derive(Clone)]
struct Authorized;

struct Login;

impl AsyncCommand<CommandPackage> for Login {
    fn key(&self) -> String {
        "LOGIN".into()
    }

    async fn execute(&self, session: &Session, _package: CommandPackage) -> HandlerResult {
        session.extensions().insert(Authorized);
        session.send("ok\r\n").await?;
        Ok(())
    }
}

struct Secret;

impl AsyncCommand<CommandPackage> for Secret {
    fn key(&self) -> String {
        "SECRET".into()
    }

    async fn execute(&self, session: &Session, _package: CommandPackage) -> HandlerResult {
        session.send("secret\r\n").await?;
        Ok(())
    }
}

struct RequireAuthorization;

impl CommandFilter<CommandPackage> for RequireAuthorization {
    async fn on_executing(&self, session: &Session, _package: &CommandPackage) -> bool {
        let authorized = session.extensions().contains::<Authorized>();
        if !authorized {
            let _ = session.send("denied\r\n").await;
        }
        authorized
    }
}

struct Audit(Arc<Mutex<Vec<String>>>);

impl CommandFilter<CommandPackage> for Audit {
    async fn on_executing(&self, _session: &Session, package: &CommandPackage) -> bool {
        self.0
            .lock()
            .unwrap()
            .push(format!("before {}", package.key));
        true
    }

    async fn on_executed(&self, _session: &Session, key: &String, result: &HandlerResult) {
        self.0
            .lock()
            .unwrap()
            .push(format!("after {key} ok={}", result.is_ok()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn command_filters_run_around_commands() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let audit = Audit(log.clone());
    let (server, address) = start(Server::builder(CommandLineFilter::default).commands(
        move |commands| {
            commands
                .add(Login)
                .add(Secret.with_filter(RequireAuthorization))
                .filter(audit);
        },
    ));
    let mut client = Client::connect(address).await;

    client.send(b"UNKNOWN\r\nSECRET\r\n").await;
    assert_eq!(client.line().await, "denied");
    client.send(b"LOGIN\r\nSECRET\r\n").await;
    assert_eq!(client.line().await, "ok");
    assert_eq!(client.line().await, "secret");

    assert_eq!(
        *log.lock().unwrap(),
        [
            "before SECRET",
            "after SECRET ok=true",
            "before LOGIN",
            "after LOGIN ok=true",
            "before SECRET",
            "after SECRET ok=true"
        ]
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manual_dispatch_filters_known_commands_and_ignores_unknown_ones() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let mut commands = supersocket::Commands::new();
    commands.add(Add).filter(Audit(events.clone()));
    let commands = Arc::new(commands);
    let (server, address) = start(
        Server::builder(CommandLineFilter::default)
            .on_package(move |session, package| {
                let commands = commands.clone();
                async move { commands.dispatch(session, package).await }
            })
            .on_error(async |_, _| ErrorAction::Close),
    );
    let mut client = Client::connect(address).await;

    client.send(b"UNKNOWN\r\nADD 2 3\r\n").await;
    assert_eq!(client.line().await, "5");
    server.shutdown().await;

    assert_eq!(*events.lock().unwrap(), ["before ADD", "after ADD ok=true"]);
}

#[derive(Debug, PartialEq)]
struct Message {
    opcode: u8,
    sequence: u16,
    body: String,
}

#[derive(Default)]
struct MessageProtocol;

impl FixedHeaderProtocol for MessageProtocol {
    type Package = Message;
    const HEADER_SIZE: usize = 5;

    fn body_length(&self, header: &[u8]) -> Result<usize, ProtocolError> {
        Ok(u16::from_be_bytes([header[1], header[2]]) as usize)
    }

    fn decode(&mut self, mut package: Bytes) -> Result<Message, ProtocolError> {
        let opcode = package.get_u8();
        package.advance(2);
        let sequence = package.get_u16();
        let body = String::from_utf8(package.to_vec())
            .map_err(|_| ProtocolError::new("body is not UTF-8"))?;
        Ok(Message {
            opcode,
            sequence,
            body,
        })
    }
}

struct MessageEncoder;

impl PackageEncoder<Message> for MessageEncoder {
    fn encode(&self, message: &Message, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        buf.put_u8(message.opcode);
        buf.put_u16(message.body.len() as u16);
        buf.put_u16(message.sequence);
        buf.put_slice(message.body.as_bytes());
        Ok(())
    }
}

fn encode(message: &Message) -> Vec<u8> {
    let mut buf = BytesMut::new();
    MessageEncoder.encode(message, &mut buf).unwrap();
    buf.to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fixed_header_protocol_handles_fragmented_input() {
    let (server, address) = start(
        Server::builder(FixedHeaderFilter::<MessageProtocol>::default).on_package(
            async |session, message| {
                let reply = Message {
                    body: message.body.to_uppercase(),
                    ..message
                };
                session.send_package(&MessageEncoder, &reply).await
            },
        ),
    );
    let mut client = Client::connect(address).await;

    let first = Message {
        opcode: 7,
        sequence: 1,
        body: "hello".into(),
    };
    let second = Message {
        opcode: 8,
        sequence: 2,
        body: String::new(),
    };
    let mut wire = encode(&first);
    wire.extend(encode(&second));
    // Byte by byte, so both the header and the body arrive in pieces.
    for byte in wire {
        client.send([byte]).await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let mut expected = encode(&Message {
        body: "HELLO".into(),
        ..first
    });
    expected.extend(encode(&second));
    assert_eq!(client.bytes(expected.len()).await, expected);

    server.shutdown().await;
}

// The first byte selects the protocol of the next package: 'Y' for packages between "Y" and
// "\x00\xff", '*' for packages between "*" and "#". After each package it switches back.
#[derive(Default)]
struct SwitchFilter {
    next: Option<BoxFilter<TextPackage>>,
}

fn switch_filter() -> BoxFilter<TextPackage> {
    Box::new(SwitchFilter::default())
}

impl PipelineFilter for SwitchFilter {
    type Package = TextPackage;

    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<TextPackage>, ProtocolError> {
        let Some(&flag) = buf.first() else {
            return Ok(None);
        };
        self.next = Some(match flag {
            b'Y' => Box::new(
                BeginEndMarkFilter::new(&b"Y"[..], &b"\x00\xff"[..], TextPackage::decode)
                    .then_switch_to(switch_filter),
            ),
            b'*' => Box::new(
                BeginEndMarkFilter::new(&b"*"[..], &b"#"[..], TextPackage::decode)
                    .then_switch_to(switch_filter),
            ),
            flag => return Err(ProtocolError::new(format!("unknown flag {flag}"))),
        });
        Ok(None)
    }

    fn next_filter(&mut self) -> Option<BoxFilter<TextPackage>> {
        self.next.take()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn next_filter_switches_protocol_mid_stream() {
    let (builder, mut reasons) = track_close_reasons(
        Server::builder(SwitchFilter::default).on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        }),
    );
    let (server, address) = start(builder);
    let mut client = Client::connect(address).await;

    client.send(b"Yhello\x00\xff*world#Yagain\x00\xff").await;
    assert_eq!(client.line().await, "hello");
    assert_eq!(client.line().await, "world");
    assert_eq!(client.line().await, "again");

    client.send(b"?bad").await;
    client.expect_closed().await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::ProtocolError);

    server.shutdown().await;
}

#[derive(Default)]
struct Chatter {
    name: Mutex<String>,
}

impl Chatter {
    fn name(&self) -> String {
        self.name.lock().unwrap().clone()
    }
}

impl SessionState for Chatter {
    async fn on_connected(session: &Session<Self>) {
        let _ = session.send("welcome\r\n").await;
    }

    async fn on_closed(session: &Session<Self>, _reason: CloseReason) {
        broadcast(session, format!("{} left\r\n", session.name())).await;
    }
}

async fn broadcast(from: &Session<Chatter>, message: String) {
    for session in from.server().sessions().all() {
        let _ = session.send(&message).await;
    }
}

struct Name;

impl AsyncCommand<CommandPackage, Chatter> for Name {
    fn key(&self) -> String {
        "NAME".into()
    }

    async fn execute(&self, session: &Session<Chatter>, package: CommandPackage) -> HandlerResult {
        *session.name.lock().unwrap() = package.body;
        Ok(())
    }
}

struct Say;

impl AsyncCommand<CommandPackage, Chatter> for Say {
    fn key(&self) -> String {
        "SAY".into()
    }

    async fn execute(&self, session: &Session<Chatter>, package: CommandPackage) -> HandlerResult {
        broadcast(session, format!("{}: {}\r\n", session.name(), package.body)).await;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_state_and_broadcast_through_the_session_container() {
    let (server, address) = start(
        Server::builder(CommandLineFilter::default)
            .session::<Chatter>()
            .commands(|commands| {
                commands.add(Name).add(Say);
            }),
    );
    let mut alice = Client::connect(address).await;
    let mut bob = Client::connect(address).await;
    assert_eq!(alice.line().await, "welcome");
    assert_eq!(bob.line().await, "welcome");
    assert_eq!(server.info().session_count(), 2);

    alice.send(b"NAME alice\r\n").await;
    bob.send(b"NAME bob\r\n").await;
    alice.send(b"SAY hi all\r\n").await;
    assert_eq!(alice.line().await, "alice: hi all");
    assert_eq!(bob.line().await, "alice: hi all");

    drop(bob);
    assert_eq!(alice.line().await, "bob left");
    assert_eq!(server.info().session_count(), 1);

    server.shutdown().await;
}

struct ConnectionLimit {
    limit: usize,
    current: AtomicUsize,
}

impl ConnectionLimit {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            current: AtomicUsize::new(0),
        }
    }
}

impl<S: SessionState> Middleware<S> for ConnectionLimit {
    async fn register_session(&self, _session: &Session<S>) -> bool {
        if self.current.fetch_add(1, Ordering::SeqCst) < self.limit {
            true
        } else {
            self.current.fetch_sub(1, Ordering::SeqCst);
            false
        }
    }

    async fn unregister_session(&self, _session: &Session<S>) {
        self.current.fetch_sub(1, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn middleware_can_reject_sessions() {
    let (builder, mut reasons) =
        track_close_reasons(echo_lines().middleware(ConnectionLimit::new(1)));
    let (server, address) = start(builder);

    let mut first = Client::connect(address).await;
    first.send(b"ping\r\n").await;
    assert_eq!(first.line().await, "ping");

    let mut second = Client::connect(address).await;
    second.expect_closed().await;

    first.send(b"still here\r\n").await;
    assert_eq!(first.line().await, "still here");
    // A rejected session never connected, so it gets no closed event.
    assert!(reasons.try_recv().is_err());

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connection_limit_holds_under_a_burst_of_connections() {
    let (server, address) = start(echo_lines().middleware(ConnectionLimit::new(5)));

    let attempts = (0..20).map(|_| {
        tokio::spawn(async move {
            let mut client = Client::connect(address).await;
            client.send(b"ping\r\n").await;
            let mut line = String::new();
            let accepted = tokio::time::timeout(
                common::WAIT,
                tokio::io::AsyncBufReadExt::read_line(client.reader(), &mut line),
            )
            .await
            .is_ok_and(|read| read.is_ok_and(|length| length > 0));
            (accepted, client)
        })
    });
    let mut accepted = 0;
    let mut clients = Vec::new();
    for attempt in attempts.collect::<Vec<_>>() {
        let (ok, client) = attempt.await.unwrap();
        accepted += usize::from(ok);
        clients.push(client);
    }
    assert_eq!(accepted, 5);
    assert_eq!(server.info().session_count(), 5);

    drop(clients);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_sessions_are_closed_with_timeout() {
    let (builder, mut reasons) = track_close_reasons(echo_lines().configure(|options| {
        options.idle_session_timeout = Some(Duration::from_millis(300));
        options.clear_idle_session_interval = Duration::from_millis(100);
    }));
    let (server, address) = start(builder);

    let mut client = Client::connect(address).await;
    client.expect_closed().await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::Timeout);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_package_is_a_protocol_error() {
    let (builder, mut reasons) =
        track_close_reasons(echo_lines().configure(|options| options.max_package_length = 16));
    let (server, address) = start(builder);

    let mut client = Client::connect(address).await;
    client.send([b'x'; 64]).await;
    client.expect_closed().await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::ProtocolError);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handler_can_close_its_session_after_sending() {
    let (builder, mut reasons) = track_close_reasons(
        Server::builder(LineFilter::default).on_package(async |session, package| {
            if package.text == "quit" {
                session.send("bye\r\n").await?;
                session.close(CloseReason::LocalClosed);
            }
            Ok(())
        }),
    );
    let (server, address) = start(builder);

    let mut client = Client::connect(address).await;
    // Packages after "quit" are not handled, but "bye" is still delivered.
    client.send(b"quit\r\nignored\r\n").await;
    assert_eq!(client.line().await, "bye");
    client.expect_closed().await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::LocalClosed);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn error_handler_decides_after_failures_and_timeouts() {
    let builder = Server::builder(LineFilter::default)
        .on_package(async |session, package| {
            match package.text.as_str() {
                "slow" => tokio::time::sleep(Duration::from_secs(60)).await,
                "fail" => return Err("fatal".into()),
                _ => {}
            }
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .on_error(async |session, error| match error {
            PackageError::Timeout(_) => {
                let _ = session.send("timed out\r\n").await;
                ErrorAction::Continue
            }
            _ => ErrorAction::Close,
        })
        .configure(|options| options.package_handling_timeout = Duration::from_millis(200));
    let (builder, mut reasons) = track_close_reasons(builder);
    let (server, address) = start(builder);

    let mut client = Client::connect(address).await;
    client.send(b"slow\r\nfast\r\nfail\r\nafter\r\n").await;
    assert_eq!(client.line().await, "timed out");
    assert_eq!(client.line().await, "fast");
    client.expect_closed().await;
    assert_eq!(
        next_reason(&mut reasons).await,
        CloseReason::ApplicationError
    );

    server.shutdown().await;
}

#[tokio::test]
async fn package_handling_timeout_includes_work_before_the_first_await() {
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .configure(|options| options.package_handling_timeout = Duration::from_millis(50))
            .on_package(async |session, package| {
                if matches!(package.text.as_str(), "slow" | "yield" | "split") {
                    // Simulate synchronous decoding or validation in the first poll. "split"
                    // spends part of its budget here and the rest awaiting I/O; the other two
                    // have already exceeded their deadline by the time they yield.
                    let synchronous = if package.text == "split" {
                        30
                    } else {
                        80
                    };
                    let started = Instant::now();
                    while started.elapsed() < Duration::from_millis(synchronous) {
                        std::hint::spin_loop();
                    }
                    if package.text == "yield" {
                        tokio::task::yield_now().await;
                    } else {
                        tokio::time::sleep(Duration::from_millis(40)).await;
                    }
                }
                session.send(format!("{}\r\n", package.text)).await?;
                Ok(())
            })
            .on_error(async |session, error| {
                assert!(matches!(error, PackageError::Timeout(_)), "{error}");
                session.send("timed out\r\n").await.unwrap();
                ErrorAction::Continue
            }),
    );
    let mut client = Client::connect(address).await;
    client.send(b"slow\r\nyield\r\nsplit\r\nfast\r\n").await;
    assert_eq!(client.line().await, "timed out");
    assert_eq!(client.line().await, "timed out");
    assert_eq!(client.line().await, "timed out");
    assert_eq!(client.line().await, "fast");
    server.shutdown().await;
}

fn slow_echo(max_in_flight: usize) -> ServerBuilder<TextPackage> {
    Server::builder(LineFilter::default)
        .on_package(async |session, package| {
            tokio::time::sleep(Duration::from_millis(300)).await;
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .configure(move |options| {
            options.package_handling = PackageHandling::Concurrent { max_in_flight }
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_handling_overlaps_packages_up_to_the_limit() {
    for (max_in_flight, at_least, below) in [(4, 300, 590), (2, 590, 890)] {
        let (server, address) = start(slow_echo(max_in_flight));
        let mut client = Client::connect(address).await;
        let started = Instant::now();
        client.send(b"a\r\nb\r\nc\r\nd\r\n").await;
        let mut lines = Vec::new();
        for _ in 0..4 {
            lines.push(client.line().await);
        }
        let elapsed = started.elapsed().as_millis();
        lines.sort();
        assert_eq!(lines, ["a", "b", "c", "d"]);
        assert!(
            (at_least..below).contains(&elapsed),
            "max_in_flight {max_in_flight}: took {elapsed} ms"
        );
        server.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_capacity_wait_does_not_dispatch_after_close() {
    let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let handler_release = release.clone();
    let server = Server::builder(LineFilter::default)
        .configure(|options| {
            options.package_handling = PackageHandling::Concurrent { max_in_flight: 1 };
        })
        .on_package(move |session, package| {
            let started = started.clone();
            let release = handler_release.clone();
            async move {
                started.send(package.text.clone()).unwrap();
                if package.text == "QUIT" {
                    release.notified().await;
                    session.close(CloseReason::LocalClosed);
                }
                Ok(())
            }
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, connection) = tokio::io::duplex(1024);
    server
        .serve_connection(connection, ConnectionInfo::default())
        .unwrap();
    peer.write_all(b"QUIT\r\nMUTATE\r\n").await.unwrap();
    assert_eq!(starts.recv().await.unwrap(), "QUIT");
    release.notify_one();
    let mut bytes = Vec::new();
    tokio::time::timeout(common::WAIT, peer.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    server.shutdown().await;
    assert!(
        starts.try_recv().is_err(),
        "a command waiting for capacity must not start after the session closes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_can_be_used_from_other_tasks_without_interleaving() {
    let (server, address) = start(Server::builder(LineFilter::default).on_package(
        async |session, _package| {
            for task in 0..8 {
                let session = session.clone();
                tokio::spawn(async move {
                    for line in 0..200 {
                        let _ = session
                            .send(format!("task{task} line{line} {}\r\n", "x".repeat(200)))
                            .await;
                    }
                });
            }
            Ok(())
        },
    ));

    let mut client = Client::connect(address).await;
    client.send(b"go\r\n").await;
    let mut next_line = [0; 8];
    for _ in 0..8 * 200 {
        let line = client.line().await;
        let (task, rest) = line
            .strip_prefix("task")
            .unwrap()
            .split_once(" line")
            .unwrap();
        let (number, padding) = rest.split_once(' ').unwrap();
        let task: usize = task.parse().unwrap();
        assert_eq!(
            number.parse::<usize>().unwrap(),
            next_line[task],
            "lines of task {task} out of order"
        );
        assert_eq!(padding.len(), 200);
        next_line[task] += 1;
    }

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_timeout_closes_sessions_whose_peer_stops_reading() {
    let builder = Server::builder(LineFilter::default)
        .on_package(async |session, _package| {
            tokio::spawn(async move {
                let chunk = vec![b'x'; 64 * 1024];
                while session.send(&chunk).await.is_ok() {}
            });
            Ok(())
        })
        .configure(|options| options.send_timeout = Some(Duration::from_millis(300)));
    let (builder, mut reasons) = track_close_reasons(builder);
    let (server, address) = start(builder);

    // Ask for a flood and never read it.
    let mut client = Client::connect(address).await;
    client.send(b"flood\r\n").await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::Timeout);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_closes_sessions_and_listeners() {
    let (builder, mut reasons) = track_close_reasons(echo_lines());
    let (server, address) = start(builder);

    let mut client = Client::connect(address).await;
    client.send(b"ping\r\n").await;
    assert_eq!(client.line().await, "ping");

    server.shutdown().await;
    client.expect_closed().await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::ServerShutdown);
    assert!(
        TcpStream::connect(address).await.is_err(),
        "the listener should be closed after shutdown"
    );
}

#[test]
fn building_with_bad_addresses_fails() {
    let bad_address = Server::builder(LineFilter::default)
        .listen("not an address")
        .build();
    assert!(matches!(
        bad_address,
        Err(supersocket::Error::InvalidAddress { .. })
    ));
}

#[test]
fn options_that_cannot_work_fail_the_build() {
    let invalid: [fn(&mut ServerOptions); 3] = [
        |options| options.package_handling = PackageHandling::Concurrent { max_in_flight: 0 },
        |options| {
            options.idle_session_timeout = Some(Duration::from_secs(60));
            options.clear_idle_session_interval = Duration::ZERO;
        },
        |options| options.max_package_length = 0,
    ];
    for configure in invalid {
        let result = Server::builder(LineFilter::default)
            .listen("127.0.0.1:0")
            .configure(configure)
            .build();
        assert!(matches!(result, Err(supersocket::Error::InvalidOptions(_))));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_send_buffer_limit_still_sends() {
    let (server, address) = start(echo_lines().configure(|options| options.send_buffer_limit = 0));
    let mut client = Client::connect(address).await;
    client.send(b"one\r\ntwo\r\nthree\r\n").await;
    assert_eq!(client.line().await, "one");
    assert_eq!(client.line().await, "two");
    assert_eq!(client.line().await, "three");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handler_panics_reach_the_error_handler_and_shutdown_still_completes() {
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .on_package(async |session, package| {
                if package.text == "boom" {
                    panic!("handler exploded");
                }
                session.send(format!("{}\r\n", package.text)).await?;
                Ok(())
            })
            .on_error(async |session, error| {
                if let PackageError::Panicked(message) = error {
                    let _ = session.send(format!("panicked: {message}\r\n")).await;
                }
                ErrorAction::Continue
            }),
    );
    let mut client = Client::connect(address).await;
    client.send(b"boom\r\nafter\r\n").await;
    assert_eq!(client.line().await, "panicked: handler exploded");
    assert_eq!(client.line().await, "after");

    tokio::time::timeout(common::WAIT, server.shutdown())
        .await
        .expect("shutdown hung after a handler panic");
    client.expect_closed().await;
}

/// Panics on `!`, otherwise cuts lines.
#[derive(Default)]
struct PanickyFilter(LineFilter);

impl PipelineFilter for PanickyFilter {
    type Package = TextPackage;

    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<TextPackage>, ProtocolError> {
        assert!(!buf.contains(&b'!'), "filter exploded");
        self.0.filter(buf)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panicking_filter_closes_only_its_session() {
    let (builder, mut reasons) = track_close_reasons(
        Server::builder(PanickyFilter::default).on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        }),
    );
    let (server, address) = start(builder);

    let mut healthy = Client::connect(address).await;
    let mut broken = Client::connect(address).await;
    broken.send(b"bad!\r\n").await;
    broken.expect_closed().await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::InternalError);

    healthy.send(b"fine\r\n").await;
    assert_eq!(healthy.line().await, "fine");
    assert_eq!(server.info().session_count(), 1);

    tokio::time::timeout(common::WAIT, server.shutdown())
        .await
        .expect("shutdown hung after a filter panic");
}

/// Counts the connected and closed events of a server.
#[derive(Default)]
struct Events {
    connected: AtomicUsize,
    closed: AtomicUsize,
}

/// A line protocol whose first line must be `hello`: the server answers `welcome`, then echoes.
fn greeting_server(events: Arc<Events>) -> ServerBuilder<TextPackage> {
    let closed = events.clone();
    Server::builder(LineFilter::default)
        .require_handshake()
        .on_connected(move |session| {
            let events = events.clone();
            async move {
                assert!(session.is_handshake_complete());
                events.connected.fetch_add(1, Ordering::SeqCst);
            }
        })
        .on_closed(move |_, _| {
            let events = closed.clone();
            async move {
                events.closed.fetch_add(1, Ordering::SeqCst);
            }
        })
        .on_package(async |session, package| {
            if session.is_handshake_complete() {
                session.send(format!("{}\r\n", package.text)).await?;
            } else if package.text == "hello" {
                // Until the handshake is complete, broadcasts cannot reach the session.
                assert!(session.server().sessions().get(session.id()).is_none());
                session.send("welcome\r\n").await?;
                session.complete_handshake();
            } else {
                session.close(CloseReason::Rejected);
            }
            Ok(())
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_connect_once_their_handshake_is_complete() {
    let events = Arc::new(Events::default());
    let (server, address) = start(greeting_server(events.clone()));

    let mut client = Client::connect(address).await;
    client.send(b"hello\r\nfirst\r\n").await;
    assert_eq!(client.line().await, "welcome");
    assert_eq!(client.line().await, "first");
    assert_eq!(server.info().session_count(), 1);
    assert_eq!(events.connected.load(Ordering::SeqCst), 1);

    // A failed handshake never connects, so it has no closed event either.
    let mut rejected = Client::connect(address).await;
    rejected.send(b"wrong\r\n").await;
    rejected.expect_closed().await;

    server.shutdown().await;
    assert_eq!(events.connected.load(Ordering::SeqCst), 1);
    assert_eq!(events.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_that_do_not_complete_the_handshake_in_time_are_closed() {
    let events = Arc::new(Events::default());
    let limit = Duration::from_millis(200);
    let (server, address) = start(
        greeting_server(events.clone()).configure(|options| options.handshake_timeout = limit),
    );

    // Data keeps arriving, but never a complete handshake: the deadline still holds.
    // The server can accept before connect() resumes.
    let started = Instant::now();
    let (mut reader, mut writer) = TcpStream::connect(address).await.unwrap().into_split();
    let trickle = tokio::spawn(async move {
        while writer.write_all(b"x").await.is_ok() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    let mut rest = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), reader.read_to_end(&mut rest))
        .await
        .expect("the server did not close the session");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= limit && elapsed < Duration::from_secs(2),
        "{elapsed:?}"
    );
    trickle.abort();

    server.shutdown().await;
    assert_eq!(events.connected.load(Ordering::SeqCst), 0);
    assert_eq!(events.closed.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn packages_before_the_handshake_are_handled_in_order() {
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .require_handshake()
            .configure(|options| {
                options.package_handling = PackageHandling::Concurrent { max_in_flight: 8 };
            })
            .on_package(async |session, package| {
                if package.text == "hello" {
                    // A slow handshake: the packages behind it must wait for it.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    session.complete_handshake();
                } else {
                    let when = if session.is_handshake_complete() {
                        "after"
                    } else {
                        "before"
                    };
                    session.send(format!("{} {when}\r\n", package.text)).await?;
                }
                Ok(())
            }),
    );
    let mut client = Client::connect(address).await;
    client.send(b"hello\r\none\r\ntwo\r\n").await;
    let mut lines = [client.line().await, client.line().await];
    lines.sort();
    assert_eq!(lines, ["one after", "two after"]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synchronous_handler_panics_do_not_skip_error_or_close_callbacks() {
    struct PanicsBeforeReturning;

    impl PackageHandler<TextPackage> for PanicsBeforeReturning {
        fn handle(
            &self,
            _session: &Session,
            package: TextPackage,
        ) -> impl Future<Output = HandlerResult> + Send {
            assert_ne!(package.text, "panic");
            std::future::ready(Ok(()))
        }

        fn closing(
            &self,
            _session: &Session,
            reason: CloseReason,
        ) -> impl Future<Output = ()> + Send {
            assert_ne!(reason, CloseReason::ApplicationError);
            std::future::ready(())
        }
    }

    let (builder, mut reasons) = track_close_reasons(
        Server::builder(LineFilter::default)
            .package_handler(PanicsBeforeReturning)
            .on_error(async |_, error| {
                assert!(matches!(error, PackageError::Panicked(_)));
                ErrorAction::Close
            }),
    );
    let (server, address) = start(builder);
    let mut client = Client::connect(address).await;

    client.send(b"panic\r\n").await;
    client.expect_closed().await;
    server.shutdown().await;

    assert_eq!(reasons.try_recv().unwrap(), CloseReason::ApplicationError);
}

struct Farewell;

impl PackageHandler<TextPackage> for Farewell {
    async fn handle(&self, session: &Session, package: TextPackage) -> HandlerResult {
        session.send(format!("{}\r\n", package.text)).await?;
        Ok(())
    }

    async fn closing(&self, session: &Session, reason: CloseReason) {
        let _ = session.send(format!("bye: {reason}\r\n")).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn package_handler_types_can_say_goodbye_when_sessions_close() {
    let (server, address) = start(Server::builder(LineFilter::default).package_handler(Farewell));
    let mut client = Client::connect(address).await;
    client.send(b"hi\r\n").await;
    assert_eq!(client.line().await, "hi");

    server.shutdown().await;
    assert_eq!(client.line().await, "bye: server shutdown");
    client.expect_closed().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handshakes_completed_by_another_task_do_not_time_out() {
    let events = Arc::new(Events::default());
    let connected = events.clone();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .require_handshake()
            .configure(|options| options.handshake_timeout = Duration::from_millis(300))
            .on_connected(move |_session| {
                let events = connected.clone();
                async move {
                    events.connected.fetch_add(1, Ordering::SeqCst);
                }
            })
            .on_package(async |session, package| {
                if session.is_handshake_complete() {
                    session.send(format!("{}\r\n", package.text)).await?;
                } else {
                    // An authorization that another task finishes.
                    let session = session.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        session.complete_handshake();
                    });
                }
                Ok(())
            }),
    );
    let mut client = Client::connect(address).await;
    client.send(b"hello\r\n").await;
    // Nothing more arrives before the handshake timeout passes.
    tokio::time::sleep(Duration::from_millis(500)).await;
    client.send(b"after\r\n").await;
    assert_eq!(client.line().await, "after");
    assert_eq!(events.connected.load(Ordering::SeqCst), 1);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_handshake_timeout_also_limits_handling() {
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .require_handshake()
            .configure(|options| options.handshake_timeout = Duration::from_millis(200))
            .on_package(async |_session, _package| {
                // A validation far slower than the handshake may take.
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(())
            }),
    );
    let mut client = Client::connect(address).await;
    client.send(b"hello\r\n").await;
    client.expect_closed().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_connection_limit_pauses_accepting() {
    let (server, address) =
        start(echo_lines().configure(|options| options.max_connections = Some(2)));
    let mut first = Client::connect(address).await;
    let second = Client::connect(address).await;
    first.send(b"one\r\n").await;
    assert_eq!(first.line().await, "one");

    // The third connection waits in the backlog until a session ends.
    let mut third = Client::connect(address).await;
    third.send(b"three\r\n").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(server.info().session_count(), 2);
    drop(second);
    assert_eq!(third.line().await, "three");
    server.shutdown().await;
}

#[tokio::test]
async fn stopping_acceptance_or_shutting_down_closes_connections_waiting_for_capacity() {
    for shutdown in [false, true] {
        let (server, address) =
            start(echo_lines().configure(|options| options.max_connections = Some(1)));
        let mut active = Client::connect(address).await;
        active.send(b"active\r\n").await;
        assert_eq!(active.line().await, "active");

        let mut waiting = Client::connect(address).await;
        waiting.send(b"waiting\r\n").await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(server.info().session_count(), 1);

        if shutdown {
            tokio::time::timeout(common::WAIT, server.shutdown())
                .await
                .expect("shutdown must cancel waiting for connection capacity");
            active.expect_closed().await;
        } else {
            server.stop_accepting();
            active.send(b"still active\r\n").await;
            assert_eq!(active.line().await, "still active");
        }
        waiting.expect_closed().await;
        server.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_accept_hook_refuses_connections_before_they_become_sessions() {
    let allow = Arc::new(AtomicBool::new(false));
    let gate = allow.clone();
    let (server, address) = start(echo_lines().on_accept(move |_| gate.load(Ordering::SeqCst)));

    let mut refused = Client::connect(address).await;
    refused.expect_closed().await;
    assert_eq!(server.info().session_count(), 0);

    allow.store(true, Ordering::SeqCst);
    let mut client = Client::connect(address).await;
    client.send(b"in\r\n").await;
    assert_eq!(client.line().await, "in");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_accepting_closes_the_listeners_but_keeps_the_sessions() {
    let (server, address) = start(echo_lines());
    let mut client = Client::connect(address).await;
    // A round trip, so that the session exists before the listener closes; connections still in
    // the backlog at that moment are reset.
    client.send(b"hello\r\n").await;
    assert_eq!(client.line().await, "hello");
    server.stop_accepting();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        TcpStream::connect(address).await.is_err(),
        "the listener should be closed"
    );
    client.send(b"still here\r\n").await;
    assert_eq!(client.line().await, "still here");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_until_stops_on_the_given_signal() {
    let server = echo_lines().listen("127.0.0.1:0").build().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(server.run_until(async {
        let _ = stopped.await;
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    stop.send(()).unwrap();
    tokio::time::timeout(common::WAIT, running)
        .await
        .expect("run_until did not stop")
        .unwrap()
        .unwrap();
}

struct FailsToStart;

impl Middleware for FailsToStart {
    fn start(&self, _server: &ServerInfo) -> Result<(), BoxError> {
        Err("no database".into())
    }
}

struct PausedStartup {
    entered: mpsc::Sender<mpsc::Sender<bool>>,
    shutdowns: Arc<AtomicUsize>,
}

impl Middleware for PausedStartup {
    fn start(&self, _server: &ServerInfo) -> Result<(), BoxError> {
        let (resume, resumed) = mpsc::channel();
        self.entered.send(resume)?;
        if !resumed.recv_timeout(WAIT)? {
            return Err("startup rejected".into());
        }

        Ok(())
    }

    fn shutdown(&self, _server: &ServerInfo) {
        self.shutdowns.fetch_add(1, Ordering::SeqCst);
    }
}

fn server_with_paused_startup() -> (
    Server<TextPackage>,
    mpsc::Receiver<mpsc::Sender<bool>>,
    Arc<AtomicUsize>,
) {
    let (entered, starting) = mpsc::channel();
    let shutdowns = Arc::new(AtomicUsize::new(0));
    let server = echo_lines()
        .middleware(PausedStartup {
            entered,
            shutdowns: shutdowns.clone(),
        })
        .build()
        .unwrap();
    (server, starting, shutdowns)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_successful_start_admits_external_connections() {
    let (server, starting, shutdowns) = server_with_paused_startup();
    let other = server.clone();
    let start = tokio::task::spawn_blocking(move || other.start());
    let resume = starting.recv_timeout(WAIT).unwrap();

    let during = server.serve_connection(common::Stall, ConnectionInfo::default());
    let status = server.status();
    let duplicate = server.start();
    resume.send(false).unwrap();
    let result = start.await.unwrap();

    assert!(matches!(during, Err(supersocket::Error::NotRunning)));
    assert_eq!(status, ServerStatus::Starting);
    assert!(matches!(duplicate, Err(supersocket::Error::AlreadyStarted)));
    assert!(matches!(result, Err(supersocket::Error::Middleware(_))));
    assert_eq!(server.status(), ServerStatus::Idle);
    assert_eq!(server.info().session_count(), 0);
    assert!(matches!(
        server.serve_connection(common::Stall, ConnectionInfo::default()),
        Err(supersocket::Error::NotRunning)
    ));

    // A retry can start normally, and draining only stops the listeners.
    let other = server.clone();
    let retry = tokio::task::spawn_blocking(move || other.start());
    starting.recv_timeout(WAIT).unwrap().send(true).unwrap();
    retry.await.unwrap().unwrap();
    server.stop_accepting();
    let (mut client, stream) = tokio::io::duplex(32);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    client.write_all(b"hi\r\n").await.unwrap();
    let mut reply = [0; 4];
    timeout(WAIT, client.read_exact(&mut reply))
        .await
        .unwrap()
        .unwrap();
    server.shutdown().await;

    assert_eq!(&reply, b"hi\r\n");
    assert_eq!(shutdowns.load(Ordering::SeqCst), 1);
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_during_startup_waits_for_rollback_and_prevents_publication() {
    let (server, starting, shutdowns) = server_with_paused_startup();
    let other = server.clone();
    let start = tokio::task::spawn_blocking(move || other.start());
    let resume = starting.recv_timeout(WAIT).unwrap();

    // Poll shutdown once and drop that waiter. The request must still stand.
    let stopped_early = tokio::select! {
        biased;
        () = server.shutdown() => true,
        () = std::future::ready(()) => false,
    };
    let status = server.status();
    let stops_before_resume = shutdowns.load(Ordering::SeqCst);
    resume.send(true).unwrap();
    let result = start.await.unwrap();
    timeout(WAIT, server.shutdown()).await.unwrap();
    server.shutdown().await;

    assert!(!stopped_early);
    assert_eq!(status, ServerStatus::Stopping);
    assert_eq!(stops_before_resume, 0);
    assert!(matches!(result, Err(supersocket::Error::NotRunning)));
    assert_eq!(shutdowns.load(Ordering::SeqCst), 1);
    assert_eq!(server.status(), ServerStatus::Stopped);
    assert!(server.start().is_err());
}

#[tokio::test]
async fn shutdown_before_start_is_final_and_skips_middleware() {
    let (server, _starting, shutdowns) = server_with_paused_startup();

    server.shutdown().await;

    assert_eq!(shutdowns.load(Ordering::SeqCst), 0);
    assert_eq!(server.status(), ServerStatus::Stopped);
    assert!(server.start().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_waits_for_middleware_cleanup_during_rollback_and_normal_shutdown() {
    struct PausedShutdown(mpsc::Sender<mpsc::Sender<()>>, Arc<AtomicUsize>);

    impl Middleware for PausedShutdown {
        fn shutdown(&self, _server: &ServerInfo) {
            if self.1.fetch_add(1, Ordering::SeqCst) == 0 {
                let (resume, resumed) = mpsc::channel();
                self.0.send(resume).unwrap();
                resumed.recv_timeout(WAIT).unwrap();
            }
        }
    }

    for rollback in [true, false] {
        let (entered, stopping) = mpsc::channel();
        let calls = Arc::new(AtomicUsize::new(0));
        let mut builder = echo_lines().middleware(PausedShutdown(entered, calls.clone()));
        if rollback {
            builder = builder.middleware(FailsToStart);
        }

        let server = builder.build().unwrap();
        let other = server.clone();
        let first = if rollback {
            tokio::task::spawn_blocking(move || {
                assert!(matches!(
                    other.start(),
                    Err(supersocket::Error::Middleware(_))
                ));
            })
        } else {
            server.start().unwrap();
            tokio::spawn(async move { other.shutdown().await })
        };
        let resume = stopping.recv_timeout(WAIT).unwrap();

        let returned_early = tokio::select! {
            biased;
            () = server.shutdown() => true,
            () = std::future::ready(()) => false,
        };
        let status = server.status();
        let admission = server.serve_connection(common::Stall, ConnectionInfo::default());
        resume.send(()).unwrap();
        timeout(WAIT, first).await.unwrap().unwrap();
        timeout(WAIT, server.shutdown()).await.unwrap();

        assert!(!returned_early);
        assert_eq!(status, ServerStatus::Stopping);
        assert!(matches!(admission, Err(supersocket::Error::NotRunning)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.status(), ServerStatus::Stopped);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_bind_can_be_retried() {
    // Hold a port, so binding it fails.
    let held = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let taken = held.local_addr().unwrap();
    let server = echo_lines().listen(taken).build().unwrap();

    let error = server.start().unwrap_err();
    assert!(matches!(error, supersocket::Error::Bind { .. }), "{error}");
    // The failed start must not leave the server marked as started: a retry binds again rather
    // than reporting AlreadyStarted.
    let error = server.start().unwrap_err();
    assert!(matches!(error, supersocket::Error::Bind { .. }), "{error}");

    // Once the port is free, the same server starts.
    drop(held);
    server.start().unwrap();
    server.shutdown().await;
}

// The platforms where the server sets SO_REUSEPORT.
#[cfg(all(
    unix,
    not(target_os = "solaris"),
    not(target_os = "illumos"),
    not(target_os = "cygwin"),
    not(target_os = "nuttx"),
))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn servers_with_reuse_port_share_an_address() {
    let reusing = |address: String| {
        echo_lines()
            .configure(move |options| {
                options.listeners.push(supersocket::ListenOptions {
                    reuse_port: true,
                    ..supersocket::ListenOptions::new(address)
                });
            })
            .build()
            .unwrap()
    };
    let first = reusing("127.0.0.1:0".into());
    let address = first.start().unwrap()[0].tcp().unwrap();
    let second = reusing(address.to_string());

    let shared = second.start().unwrap();
    let mut client = Client::connect(address).await;
    client.send(b"hello\r\n").await;

    assert_eq!(shared[0].tcp(), Some(address));

    // Whichever server the kernel picks has the only session.
    assert_eq!(client.line().await, "hello");
    assert_eq!(
        first.info().session_count() + second.info().session_count(),
        1
    );

    // A socket without the option cannot join them.
    match echo_lines().listen(address).build().unwrap().start() {
        Err(supersocket::Error::Bind { source, .. }) => {
            assert_eq!(source.kind(), std::io::ErrorKind::AddrInUse, "{source}");
        }
        other => panic!("expected a bind error, got {other:?}"),
    }

    first.shutdown().await;
    second.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_middleware_that_fails_to_start_stops_the_server_from_starting() {
    let server = echo_lines()
        .middleware(FailsToStart)
        .listen("127.0.0.1:0")
        .build()
        .unwrap();
    let error = server.start().unwrap_err();
    assert!(
        matches!(error, supersocket::Error::Middleware(_)),
        "{error}"
    );
    // Starting can be tried again; the failure did not leave the server half started.
    let error = server.start().unwrap_err();
    assert!(
        matches!(error, supersocket::Error::Middleware(_)),
        "{error}"
    );
}

struct Visitor {
    from: SocketAddr,
}

impl SessionState for Visitor {}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_state_can_be_built_from_the_connection() {
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .session_with(|connection| Visitor {
                from: connection.remote_addr(),
            })
            .on_package(async |session, package| {
                session
                    .send(format!("{} from {}\r\n", package.text, session.from))
                    .await?;
                Ok(())
            }),
    );
    let mut client = Client::connect(address).await;
    client.send(b"hi\r\n").await;
    let line = client.line().await;
    assert!(line.starts_with("hi from 127.0.0.1:"), "{line}");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listeners_take_host_names_and_socket_addresses() {
    let server = echo_lines().listen("localhost:0").build().unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();
    assert!(address.ip().is_loopback());
    server.shutdown().await;

    let bound: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let server = echo_lines().listen(bound).build().unwrap();
    assert_eq!(server.start().unwrap()[0].tcp().unwrap().ip(), bound.ip());
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broadcasts_with_try_send_skip_full_sessions() {
    let (server, address) = start(echo_lines().configure(|options| options.send_buffer_limit = 16));

    // One real client that reads, so a broadcast reaches it.
    let mut reader = Client::connect(address).await;
    reader.send(b"warm up\r\n").await;
    assert_eq!(reader.line().await, "warm up");

    // A session whose stream never drains, so its send queue stays full however the platform
    // buffers sockets. It is marked with a distinctive address so the test can find it.
    let stuck_addr: SocketAddr = "203.0.113.9:9".parse().unwrap();
    server
        .serve_connection(common::Stall, ConnectionInfo::new(stuck_addr, stuck_addr))
        .unwrap();
    tokio::time::timeout(common::WAIT, async {
        while server.info().session_count() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both sessions did not register");

    // Fill the stuck session past the send buffer limit; its writer never drains it.
    let stuck = server
        .info()
        .sessions()
        .find(|session| session.remote_addr() == stuck_addr)
        .pop()
        .unwrap();
    stuck.try_send([0u8; 64]).unwrap();

    // A broadcast with try_send reaches the reader and skips the full session, without waiting.
    let (mut sent, mut skipped) = (0, 0);
    server
        .info()
        .sessions()
        .for_each(|session| match session.try_send("news\r\n") {
            Ok(()) => sent += 1,
            Err(_) => skipped += 1,
        });
    assert_eq!((sent, skipped), (1, 1));
    assert_eq!(reader.line().await, "news");

    // Sessions compare by identity and are kept in maps by id, for rooms and the like.
    let sessions = server.info().sessions().all();
    let members: HashMap<u64, Session> = sessions.iter().map(|s| (s.id(), s.clone())).collect();
    assert_eq!(members.len(), 2);
    assert_eq!(members[&sessions[0].id()], sessions[0]);
    assert_ne!(sessions[0], sessions[1]);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_and_session_status_follow_their_lives() {
    /// Records the status a session has while it is being registered.
    struct Observer(Arc<Mutex<Vec<SessionStatus>>>);

    impl Middleware for Observer {
        async fn register_session(&self, session: &Session) -> bool {
            self.0.lock().unwrap().push(session.status());
            true
        }
    }

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (sender, mut closed) = tokio::sync::mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .middleware(Observer(seen.clone()))
        .on_connected({
            let seen = seen.clone();
            move |session| {
                let seen = seen.clone();
                async move {
                    seen.lock().unwrap().push(session.status());
                }
            }
        })
        .on_package(async |session, package| {
            session
                .send(format!("{} {}\r\n", package.text, session.status()))
                .await?;
            session.close(CloseReason::LocalClosed);
            Ok(())
        })
        .on_closed(move |session, _| {
            let sender = sender.clone();
            async move {
                let _ = sender.send((session.status(), session));
            }
        })
        .listen("127.0.0.1:0")
        .build()
        .unwrap();
    assert_eq!(server.status(), ServerStatus::Idle);
    let address = server.start().unwrap()[0].tcp().unwrap();
    assert_eq!(server.status(), ServerStatus::Running);

    let mut client = Client::connect(address).await;
    client.send(b"hi\r\n").await;
    assert_eq!(client.line().await, "hi connected");
    let (while_closing, session) = timeout(WAIT, closed.recv()).await.unwrap().unwrap();
    assert_eq!(while_closing, SessionStatus::Closing);
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [SessionStatus::Connecting, SessionStatus::Connected]
    );
    // Once the closed handlers have run, the session is closed for good.
    timeout(WAIT, async {
        while session.status() != SessionStatus::Closed {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the session did not reach the closed status");
    assert!(session.is_closed());

    server.stop_accepting();
    assert_eq!(server.status(), ServerStatus::Draining);
    server.shutdown().await;
    assert_eq!(server.status(), ServerStatus::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_with_maps_packages_before_dispatch() {
    let errors = Arc::new(AtomicUsize::new(0));
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .commands_with(
                |line: TextPackage| {
                    if line.text.is_empty() {
                        return Ok(None);
                    }
                    if line.text.starts_with('!') {
                        return Err(ProtocolError::new("comments are not commands"));
                    }
                    CommandPackage::decode(Bytes::from(line.text)).map(Some)
                },
                |commands| {
                    commands.add(Add).on_unknown(async |session, package| {
                        session.send(format!("unknown {}\r\n", package.key)).await?;
                        Ok(())
                    });
                },
            )
            .on_error({
                let errors = errors.clone();
                move |_, error| {
                    let errors = errors.clone();
                    async move {
                        assert!(matches!(error, PackageError::Handler(_)), "{error}");
                        errors.fetch_add(1, Ordering::SeqCst);
                        ErrorAction::Continue
                    }
                }
            }),
    );
    let mut client = Client::connect(address).await;
    client
        .send(b"ADD 1 2\r\n\r\n!comment\r\nMUL 2\r\nADD 4 5\r\n")
        .await;
    assert_eq!(client.line().await, "3");
    assert_eq!(client.line().await, "unknown MUL");
    assert_eq!(client.line().await, "9");
    assert_eq!(errors.load(Ordering::SeqCst), 1);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_with_and_send_fmt_write_straight_into_the_send_buffer() {
    let (server, address) = start(Server::builder(LineFilter::default).on_package(
        async |session, package| {
            // A writer that fails leaves nothing behind.
            let failed = session
                .send_with(|buf| {
                    buf.extend_from_slice(b"never sent\r\n");
                    Err::<(), _>(std::io::Error::other("changed my mind"))
                })
                .await;
            assert_eq!(failed.unwrap_err().to_string(), "changed my mind");
            send_fmt!(
                session,
                "{} has {} bytes\r\n",
                package.text,
                package.text.len()
            )
            .await?;
            session.try_send_with(|buf| {
                buf.extend_from_slice(b"done\r\n");
                Ok::<_, std::io::Error>(())
            })?;
            Ok(())
        },
    ));
    let mut client = Client::connect(address).await;
    client.send(b"hello\r\n").await;
    assert_eq!(client.line().await, "hello has 5 bytes");
    assert_eq!(client.line().await, "done");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_can_hand_their_connection_over() {
    let (builder, mut reasons) = track_close_reasons(Server::builder(LineFilter::default));
    let (server, address) = start(builder.on_package(async |session, package| {
        if package.text != "RAW" {
            session.send(format!("{}\r\n", package.text)).await?;
            return Ok(());
        }
        // The goodbye is queued before the hand-over and arrives first.
        session.send("switching to raw mode\r\n").await?;
        let detaching = session.detach()?;
        // No clone may queue another byte, even before this handler returns.
        let other = session.clone();
        let message = Message {
            opcode: 1,
            sequence: 1,
            body: "late".into(),
        };
        assert!(session.detach().is_err());
        for late in [
            session.send(b"late").await,
            other.try_send(b"late"),
            session.send_vectored(&[b"la", b"te"]).await,
            other.try_send_vectored(&[b"la", b"te"]),
            session
                .send_with(|_| panic!("encoder ran after detach"))
                .await,
            other.try_send_with(|_| panic!("encoder ran after detach")),
            session
                .send_package(&MessageEncoder, &message)
                .await
                .map_err(|error| *error.downcast::<std::io::Error>().unwrap()),
            send_fmt!(session, "late").await,
            other.send_last(b"late"),
        ] {
            assert_eq!(late.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
        }

        tokio::spawn(async move {
            let connection = detaching.await.expect("the connection was handed over");
            let mut stream = connection.into_stream();
            // Everything that arrived after the RAW line is still there.
            let mut buf = [0u8; 3];
            stream.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"abc");
            stream.write_all(b"ABC").await.unwrap();
            stream.shutdown().await.unwrap();
        });
        Ok(())
    }));
    let mut client = Client::connect(address).await;
    client.send(b"hello\r\n").await;
    assert_eq!(client.line().await, "hello");
    // The bytes after the RAW line arrive in the same write, read ahead by the session.
    client.send(b"RAW\r\nabc").await;
    assert_eq!(client.line().await, "switching to raw mode");
    assert_eq!(client.bytes(3).await, b"ABC");
    assert_eq!(next_reason(&mut reasons).await, CloseReason::Detached);
    timeout(WAIT, async {
        while server.info().session_count() != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the detached session stayed in the container");
    client.expect_closed().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn detach_wakes_blocked_senders_and_preserves_the_writer_during_shutdown() {
    let (outcome, mut outcomes) = tokio::sync::mpsc::unbounded_channel();
    let (builder, mut reasons) = track_close_reasons(Server::builder(LineFilter::default));
    let server = builder
        .configure(|options| options.send_buffer_limit = 1)
        .on_package(move |session, _| {
            let outcome = outcome.clone();
            async move {
                session.send(b"before").await?;

                // Poll both sends against a full queue before detaching. The handler cannot
                // return until they wake, and the peer will not read until they do.
                let (late, encoded, pending) = tokio::join!(
                    biased;
                    session.send(b"late"),
                    session.send_with::<std::io::Error>(|_| panic!("encoder ran after detach")),
                    async { session.detach() },
                );
                outcome.send((late, encoded, pending?)).unwrap();
                Ok(())
            }
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, connection) = tokio::io::duplex(4);
    server
        .serve_connection(connection, ConnectionInfo::default())
        .unwrap();

    peer.write_all(b"RAW\r\n").await.unwrap();
    let (late, encoded, pending) = timeout(WAIT, outcomes.recv()).await.unwrap().unwrap();
    for send in [late, encoded] {
        assert_eq!(send.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
    }

    // Start shutdown while the writer still has part of "before" to flush.
    let mut received = Vec::new();
    timeout(WAIT, async {
        let (_, _, read) = tokio::join!(
            biased;
            server.shutdown(),
            async {
                let mut raw = pending.await.unwrap().into_stream();
                raw.write_all(b"raw").await.unwrap();
                raw.shutdown().await.unwrap();
            },
            peer.read_to_end(&mut received),
        );
        read.unwrap();
    })
    .await
    .unwrap();

    assert_eq!(received, b"beforeraw");
    assert_eq!(next_reason(&mut reasons).await, CloseReason::Detached);
}

#[test]
fn detach_can_be_requested_inside_the_last_encoder() {
    // A reentrant mutex deadlock would also stall Tokio's timer. Bound the whole runtime
    // from another thread so this regression always reports a failure.
    let (done, outcome) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let (server, address) = start(Server::builder(LineFilter::default).on_package(
                move |session, _| {
                    let sent = session.try_send_with(|buf| {
                        sender.send(session.detach()?).unwrap();
                        buf.extend_from_slice(b"before");
                        Ok::<_, BoxError>(())
                    });
                    std::future::ready(sent)
                },
            ));
            let mut client = Client::connect(address).await;

            client.send(b"RAW\r\n").await;
            let mut raw = receiver.recv().await.unwrap().await.unwrap().into_stream();
            raw.write_all(b"raw").await.unwrap();
            server.shutdown().await;
            done.send(client.bytes(9).await).unwrap();
        });
    });

    assert_eq!(outcome.recv_timeout(WAIT).unwrap(), b"beforeraw");
    worker.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_that_keep_sending_are_not_idle() {
    let (builder, mut reasons) = track_close_reasons(
        Server::builder(LineFilter::default)
            .on_connected(async |session| {
                // A push stream: the client never sends anything after connecting.
                tokio::spawn(async move {
                    for _ in 0..20 {
                        if session.send("tick\r\n").await.is_err() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                });
            })
            .configure(|options| {
                options.idle_session_timeout = Some(Duration::from_millis(100));
                options.clear_idle_session_interval = Duration::from_millis(20);
            }),
    );
    let (server, address) = start(builder);
    let mut client = Client::connect(address).await;
    for _ in 0..10 {
        assert_eq!(client.line().await, "tick");
    }
    assert!(
        reasons.try_recv().is_err(),
        "a session that sends is not idle"
    );
    // Once the pushing stops, the session is idle and closed.
    assert_eq!(next_reason(&mut reasons).await, CloseReason::Timeout);
    server.shutdown().await;
}

/// Writes fail, reads never deliver anything but what the test put there.
struct BrokenWriter;

impl tokio::io::AsyncWrite for BrokenWriter {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::task::Poll::Ready(Err(std::io::ErrorKind::ConnectionReset.into()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

// The handler must request detachment before the writer gets to fail.
#[tokio::test]
async fn a_connection_whose_goodbye_fails_is_not_handed_over() {
    let (outcome, mut outcomes) = tokio::sync::mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .on_package(move |session, _package| {
            let outcome = outcome.clone();
            async move {
                session.send("goodbye\r\n").await?;
                let detaching = session.detach()?;
                tokio::spawn(async move {
                    let _ = outcome.send(detaching.await.is_some());
                });
                Ok(())
            }
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, side) = tokio::io::duplex(64);
    let (reader, _writer) = tokio::io::split(side);
    server
        .serve_connection(
            tokio::io::join(reader, BrokenWriter),
            ConnectionInfo::default(),
        )
        .unwrap();
    peer.write_all(b"RAW\r\n").await.unwrap();
    let handed_over = timeout(WAIT, outcomes.recv()).await.unwrap().unwrap();
    assert!(!handed_over, "a dead connection must not be handed over");
    server.shutdown().await;
}

// Intentionally not Clone, exercising #04 request projection without P: Clone.
struct NonCloneCommand {
    key: String,
    req_id: String,
    arg: String,
}

impl supersocket::KeyedPackage for NonCloneCommand {
    type Key = String;

    fn key(&self) -> &String {
        &self.key
    }
}

#[derive(Default)]
struct NonCloneCommandFilter;

impl PipelineFilter for NonCloneCommandFilter {
    type Package = NonCloneCommand;

    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<NonCloneCommand>, ProtocolError> {
        let Some(end) = buf.windows(2).position(|w| w == b"\r\n") else {
            return Ok(None);
        };
        let line = buf.split_to(end + 2);
        let text = std::str::from_utf8(&line[..end])?;
        let mut parts = text.splitn(3, ' ');
        Ok(Some(NonCloneCommand {
            key: parts.next().unwrap_or("").to_owned(),
            req_id: parts.next().unwrap_or("").to_owned(),
            arg: parts.next().unwrap_or("").to_owned(),
        }))
    }
}

struct TrackedWork {
    label: &'static str,
    hold_first: Arc<tokio::sync::Notify>,
    first_entered: Arc<tokio::sync::Notify>,
}

impl AsyncCommand<NonCloneCommand> for TrackedWork {
    fn key(&self) -> String {
        "WORK".into()
    }

    async fn execute(&self, session: &Session, package: NonCloneCommand) -> HandlerResult {
        if package.req_id == "r1" {
            self.first_entered.notify_one();
            self.hold_first.notified().await;
        }
        if package.arg == "err" {
            return Err("same error".into());
        }

        session
            .send(format!(
                "{}:{}:{}\r\n",
                self.label, package.req_id, package.arg
            ))
            .await?;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn command_filter_context_pairs_concurrent_invocations_without_cloning_packages() {
    let audit_log = Arc::new(Mutex::new(Vec::new()));
    let hold_first = Arc::new(tokio::sync::Notify::new());
    let first_entered = Arc::new(tokio::sync::Notify::new());
    let command = TrackedWork {
        label: "worker-a",
        hold_first: hold_first.clone(),
        first_entered: first_entered.clone(),
    };

    let local_log = audit_log.clone();
    let global_log = audit_log.clone();
    let (server, address) = start(
        Server::builder(NonCloneCommandFilter::default)
            .configure(|options| {
                options.package_handling = PackageHandling::Concurrent { max_in_flight: 4 };
            })
            .commands(move |commands| {
                commands
                    .add(
                        command
                            .with_filter(RequireAuthorizationForNonClone)
                            .with_projected_filter(
                                |ctx, pkg| {
                                    let label =
                                        ctx.command::<TrackedWork>().map_or("unknown", |c| c.label);
                                    (pkg.arg != "skip").then(|| (pkg.req_id.clone(), label))
                                },
                                move |ctx, (req_id, label), result| {
                                    local_log.lock().unwrap().push(format!(
                                        "local:{}:{req_id}:{label}:ok={}",
                                        ctx.key(),
                                        result.is_ok()
                                    ));
                                },
                            ),
                    )
                    .filter_with(
                        |ctx, pkg| {
                            Some((
                                pkg.req_id.clone(),
                                Instant::now(),
                                ctx.command_name(),
                                ctx.command::<TrackedWork>().map(|c| c.label),
                            ))
                        },
                        move |ctx, (req_id, started, cmd_name, label), result| {
                            let _ = started.elapsed();
                            assert!(cmd_name.ends_with("TrackedWork"), "{cmd_name}");
                            assert_eq!(label, Some("worker-a"));
                            global_log.lock().unwrap().push(format!(
                                "global:{}:{req_id}:ok={}",
                                ctx.key(),
                                result.is_ok()
                            ));
                        },
                    );
            })
            .on_error(async |session, _| {
                let _ = session.send("failed\r\n").await;
                ErrorAction::Continue
            }),
    );

    let mut client = Client::connect(address).await;
    client.send(b"WORK r1 ok\r\n").await;
    timeout(WAIT, first_entered.notified()).await.unwrap();

    // r2 fails and r3 is skipped by per-command filter while r1 is still running on the same key.
    client.send(b"WORK r2 err\r\nWORK r3 skip\r\n").await;
    assert_eq!(client.line().await, "failed");

    hold_first.notify_one();
    assert_eq!(client.line().await, "worker-a:r1:ok");

    server.shutdown().await;

    let log = audit_log.lock().unwrap().clone();
    assert!(
        log.contains(&"local:WORK:r2:worker-a:ok=false".to_owned()),
        "{log:?}"
    );
    assert!(
        log.contains(&"global:WORK:r2:ok=false".to_owned()),
        "{log:?}"
    );
    assert!(
        log.contains(&"local:WORK:r1:worker-a:ok=true".to_owned()),
        "{log:?}"
    );
    assert!(
        log.contains(&"global:WORK:r1:ok=true".to_owned()),
        "{log:?}"
    );
    assert!(
        !log.iter().any(|entry| entry.starts_with("local:WORK:r3:")),
        "{log:?}"
    );
    assert!(
        log.contains(&"global:WORK:r3:ok=true".to_owned()),
        "{log:?}"
    );
}

struct RequireAuthorizationForNonClone;

impl CommandFilter<NonCloneCommand> for RequireAuthorizationForNonClone {}

#[derive(Default)]
struct MultiStageEcho {
    body_len: usize,
}

enum EchoStage {
    Header,
    Tag(usize),
    Body(usize),
}

impl supersocket::proto::PackagePartsProtocol for MultiStageEcho {
    type Partial = (String, Vec<u8>);
    type Package = String;
    type Stage = EchoStage;

    fn start(&mut self) -> (Self::Partial, Self::Stage) {
        ((String::new(), Vec::new()), EchoStage::Header)
    }

    fn process(
        &mut self,
        stage: &mut Self::Stage,
        partial: &mut Self::Partial,
        buf: &mut BytesMut,
        ctx: &supersocket::proto::PartContext,
    ) -> Result<supersocket::proto::PartStep<Self::Stage>, ProtocolError> {
        use supersocket::proto::PartStep;
        match *stage {
            EchoStage::Header => {
                if buf.len() < 2 {
                    return Ok(PartStep::NeedMore);
                }
                let tag_len = buf[0] as usize;
                let body_len = buf[1] as usize;
                if tag_len == 0xff {
                    // Simulate a buggy zero-byte transition cycle without consuming bytes.
                    return Ok(PartStep::Next(EchoStage::Header));
                }
                buf.advance(2);
                ctx.check_length(buf, tag_len)?;
                self.body_len = body_len;
                Ok(PartStep::Next(EchoStage::Tag(tag_len)))
            }
            EchoStage::Tag(len) => {
                if buf.len() < len {
                    return Ok(PartStep::NeedMore);
                }
                partial.0 = String::from_utf8(buf.split_to(len).to_vec())?;
                ctx.check_length(buf, self.body_len)?;
                Ok(PartStep::Next(EchoStage::Body(self.body_len)))
            }
            EchoStage::Body(len) => {
                if buf.len() < len {
                    return Ok(PartStep::NeedMore);
                }
                partial.1 = buf.split_to(len).to_vec();
                Ok(PartStep::Complete)
            }
        }
    }

    fn finish(&mut self, (tag, body): Self::Partial) -> Result<String, ProtocolError> {
        Ok(format!("{tag}={}", String::from_utf8(body)?))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_stage_pipeline_filter_drives_real_sessions_and_enforces_bounds() {
    let builder = Server::builder(|| {
        supersocket::proto::PackagePartsFilter::new(MultiStageEcho::default())
            .max_package_length(10)
            .max_transitions(4)
    })
    .on_package(async |session, package| {
        session.send(format!("{package}\r\n")).await?;
        Ok(())
    });
    let (builder, mut reasons) = track_close_reasons(builder);
    let (server, address) = start(builder);

    // Client 1: fragmented + pipelined frames (including 0-byte body).
    let mut client = Client::connect(address).await;
    let wire = b"\x01\x03kabc\x02\x00hi";
    for chunk in wire.chunks(2) {
        client.send(chunk).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(client.line().await, "k=abc");
    assert_eq!(client.line().await, "hi=");
    drop(client);
    assert_eq!(next_reason(&mut reasons).await, CloseReason::RemoteClosed);

    // Client 2: triggers zero-progress stage cycle -> closed with ProtocolError.
    let mut stalled = Client::connect(address).await;
    stalled.send(b"\xff\x00").await;
    stalled.expect_closed().await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::ProtocolError);

    // Client 3: exceeds max_package_length(10) across stages -> closed with ProtocolError.
    let mut oversized = Client::connect(address).await;
    oversized.send(b"\x04\x05tag!12345").await;
    oversized.expect_closed().await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::ProtocolError);

    server.shutdown().await;
}

#[tokio::test]
async fn expired_handshake_deadline_before_first_poll_closes_without_middleware() {
    let limit = Duration::from_millis(20);

    for require_handshake in [false, true] {
        let connected = Arc::new(AtomicBool::new(false));
        let handled = Arc::new(AtomicBool::new(false));
        let on_connected = connected.clone();
        let on_package = handled.clone();
        let mut builder = Server::builder(LineFilter::default)
            .configure(move |options| options.handshake_timeout = limit)
            .on_connected(move |_| {
                on_connected.store(true, Ordering::SeqCst);
                async {}
            })
            .on_package(move |session, _| {
                on_package.store(true, Ordering::SeqCst);
                session.complete_handshake();
                async { Ok(()) }
            });
        if require_handshake {
            builder = builder.require_handshake();
        }

        let server = builder.build().unwrap();
        server.start().unwrap();

        let (mut peer, stream) = tokio::io::duplex(64);
        if require_handshake {
            server
                .serve_connection_with_handshake(
                    stream,
                    ConnectionInfo::default(),
                    TextPackage {
                        text: String::from("HELLO"),
                    },
                    LineFilter::default(),
                    BytesMut::new(),
                )
                .unwrap();
        } else {
            server
                .serve_connection(stream, ConnectionInfo::default())
                .unwrap();
        }

        // Keep the single runtime thread busy past the deadline before the task is first polled.
        let past_deadline = tokio::time::Instant::now() + limit + Duration::from_millis(20);
        while tokio::time::Instant::now() < past_deadline {
            std::thread::sleep(limit);
        }

        tokio::task::yield_now().await;

        let mut rest = Vec::new();
        let read = timeout(WAIT, peer.read_to_end(&mut rest))
            .await
            .expect("peer did not see the connection closed")
            .unwrap();
        assert_eq!(read, 0);

        server.shutdown().await;
        assert!(!connected.load(Ordering::SeqCst));
        assert!(!handled.load(Ordering::SeqCst));
        assert_eq!(server.info().session_count(), 0);
    }
}

#[tokio::test]
async fn expired_handshake_deadline_before_first_poll_closes_with_middleware() {
    struct Probe(Arc<AtomicBool>);

    impl Middleware for Probe {
        async fn register_session(&self, _session: &Session) -> bool {
            self.0.store(true, Ordering::SeqCst);
            true
        }
    }

    let limit = Duration::from_millis(20);
    let registered = Arc::new(AtomicBool::new(false));
    let connected = Arc::new(AtomicBool::new(false));
    let on_connected = connected.clone();
    let server = Server::builder(LineFilter::default)
        .middleware(Probe(registered.clone()))
        .configure(move |options| options.handshake_timeout = limit)
        .on_connected(move |_| {
            on_connected.store(true, Ordering::SeqCst);
            async {}
        })
        .build()
        .unwrap();
    server.start().unwrap();

    let (mut peer, stream) = tokio::io::duplex(64);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();

    // Keep the single runtime thread busy past the deadline before the task is first polled.
    let past_deadline = tokio::time::Instant::now() + limit + Duration::from_millis(20);
    while tokio::time::Instant::now() < past_deadline {
        std::thread::sleep(limit);
    }

    tokio::task::yield_now().await;

    let mut rest = Vec::new();
    let read = timeout(WAIT, peer.read_to_end(&mut rest))
        .await
        .expect("peer did not see the connection closed")
        .unwrap();
    assert_eq!(read, 0);

    server.shutdown().await;
    assert!(!registered.load(Ordering::SeqCst));
    assert!(!connected.load(Ordering::SeqCst));
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expired_handshake_deadline_on_plain_tcp_closes_without_middleware() {
    let limit = Duration::from_millis(20);
    let connected = Arc::new(AtomicBool::new(false));
    let on_connected = connected.clone();
    let (server, address) = start(
        echo_lines()
            .configure(move |options| options.handshake_timeout = limit)
            .on_accept(move |_| {
                let past_deadline = tokio::time::Instant::now() + limit + Duration::from_millis(20);
                while tokio::time::Instant::now() < past_deadline {
                    std::thread::sleep(limit);
                }

                true
            })
            .on_connected(move |_| {
                on_connected.store(true, Ordering::SeqCst);
                async {}
            }),
    );

    let mut client = Client::connect(address).await;
    client.expect_closed().await;

    server.shutdown().await;
    assert!(!connected.load(Ordering::SeqCst));
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_for_a_connection_slot_does_not_count_toward_handshake_timeout() {
    struct Incoming(tokio::sync::mpsc::Receiver<supersocket::BoxStream>);

    impl supersocket::Listener for Incoming {
        fn local_addr(&self) -> supersocket::ListenAddr {
            supersocket::ListenAddr::Other("memory".into())
        }

        async fn accept(
            &mut self,
        ) -> std::io::Result<Option<(supersocket::BoxStream, ConnectionInfo)>> {
            Ok(self
                .0
                .recv()
                .await
                .map(|stream| (stream, ConnectionInfo::default())))
        }
    }

    let limit = Duration::from_millis(200);
    let wait = limit + Duration::from_millis(100);

    // TCP listener (`accept_loop`).
    let (server, address) = start(echo_lines().configure(move |options| {
        options.max_connections = Some(1);
        options.handshake_timeout = limit;
    }));
    let mut first = Client::connect(address).await;
    first.send(b"one\r\n").await;
    assert_eq!(first.line().await, "one");

    let mut second = Client::connect(address).await;
    second.send(b"two\r\n").await;
    tokio::time::sleep(wait).await;
    assert_eq!(server.info().session_count(), 1);

    drop(first);
    assert_eq!(second.line().await, "two");
    server.shutdown().await;

    // Custom listener (`custom_accept_loop`).
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let server = echo_lines()
        .listener(Incoming(rx))
        .configure(move |options| {
            options.max_connections = Some(1);
            options.handshake_timeout = limit;
        })
        .build()
        .unwrap();
    server.start().unwrap();

    let (peer1, stream1) = tokio::io::duplex(64);
    tx.send(Box::new(stream1)).await.unwrap();
    let (r1, w1) = tokio::io::split(peer1);
    let mut first = Client::new(r1, w1);
    first.send(b"one\r\n").await;
    assert_eq!(first.line().await, "one");

    let (peer2, stream2) = tokio::io::duplex(64);
    tx.send(Box::new(stream2)).await.unwrap();

    // The one-slot channel has room again only after the listener accepted the stream.
    drop(timeout(WAIT, tx.reserve()).await.unwrap().unwrap());
    tokio::time::sleep(wait).await;
    assert_eq!(server.info().session_count(), 1);

    drop(first);
    let (r2, w2) = tokio::io::split(peer2);
    let mut second = Client::new(r2, w2);
    second.send(b"two\r\n").await;
    assert_eq!(second.line().await, "two");
    server.shutdown().await;
}
