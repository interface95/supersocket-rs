//! Integration tests for running server sessions on a dedicated [`WorkerPool`].

mod common;

use std::{
    collections::{HashMap, HashSet},
    io,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use common::{Client, WAIT, next_reason, start, track_close_reasons};
use supersocket::{
    BoxError, BoxStream, ConnectionInfo, ConnectionParts, Detached, Error, ListenAddr,
    ListenOptions, Listener, PackageHandling, ServerBuilder, ServerInfo, ServerStatus,
    SessionStore, StreamLayer, WorkerHandoff, WorkerPool, WorkerPoolError, bytes::BytesMut,
    prelude::*,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{Barrier, mpsc},
    time::timeout,
};

const WORKER_PREFIX: &str = "supersocket-worker-";

fn current_thread_name() -> String {
    std::thread::current()
        .name()
        .unwrap_or("<unnamed>")
        .to_owned()
}

fn is_worker_thread(name: &str) -> bool {
    name.starts_with(WORKER_PREFIX)
}

fn worker_echo_builder(pool: WorkerPool, handoff: WorkerHandoff) -> ServerBuilder<TextPackage> {
    Server::builder(LineFilter::default)
        .worker_pool(pool)
        .worker_handoff(handoff)
        .on_package(async |session, package| {
            let reply = format!("{}:{}\r\n", package.text, current_thread_name());
            session.send(reply).await?;
            Ok(())
        })
}

fn split_tagged_reply(line: &str) -> (&str, &str) {
    line.split_once(':')
        .unwrap_or_else(|| panic!("expected '<payload>:<thread>' reply, got {line:?}"))
}

async fn check_round_robin_distribution(handoff: WorkerHandoff) {
    let pool = WorkerPool::new(3).unwrap();
    let (server, address) = start(worker_echo_builder(pool.clone(), handoff));

    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut clients = Vec::with_capacity(12);
    for index in 0..12 {
        let mut client = Client::connect(address).await;
        client.send(format!("conn-{index}\r\n")).await;
        let line = client.line().await;
        let (payload, thread) = split_tagged_reply(&line);
        assert_eq!(payload, format!("conn-{index}"));
        assert!(
            is_worker_thread(thread),
            "expected session {index} on a worker thread, got {thread:?}"
        );
        *counts.entry(thread.to_owned()).or_default() += 1;
        clients.push(client);
    }

    assert_eq!(counts.len(), 3, "expected all 3 workers used: {counts:?}");
    for worker_index in 0..3 {
        let name = format!("{WORKER_PREFIX}{worker_index}");
        assert_eq!(
            counts.get(&name).copied(),
            Some(4),
            "worker {name} should receive 4 connections: {counts:?}"
        );
    }

    drop(clients);
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn round_robin_distributes_twelve_connections_across_three_workers_enter() {
    check_round_robin_distribution(WorkerHandoff::Enter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn round_robin_distributes_twelve_connections_across_three_workers_reregister() {
    check_round_robin_distribution(WorkerHandoff::Reregister).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_packages_of_a_connection_stay_on_the_same_worker_thread() {
    let pool = WorkerPool::new(4).unwrap();
    let (connected_tx, mut connected_rx) = mpsc::unbounded_channel();
    let (closed_tx, mut closed_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .on_connected(move |_| {
                let connected_tx = connected_tx.clone();
                async move {
                    let _ = connected_tx.send(current_thread_name());
                }
            })
            .on_closed(move |_, _| {
                let closed_tx = closed_tx.clone();
                async move {
                    let _ = closed_tx.send(current_thread_name());
                }
            })
            .on_package(async |session, package| {
                let before = current_thread_name();
                tokio::task::yield_now().await;
                let after = current_thread_name();
                session
                    .send(format!("{}:{before}:{after}\r\n", package.text))
                    .await?;
                Ok(())
            }),
    );

    let mut client = Client::connect(address).await;
    let connected_thread = timeout(WAIT, connected_rx.recv()).await.unwrap().unwrap();

    assert!(
        is_worker_thread(&connected_thread),
        "expected on_connected on a worker thread, got {connected_thread:?}"
    );

    for seq in 0..50 {
        client.send(format!("pkg-{seq}\r\n")).await;
        let line = client.line().await;
        let mut parts = line.split(':');
        let payload = parts.next().unwrap();
        let before = parts.next().unwrap();
        let after = parts.next().unwrap();
        assert_eq!(payload, format!("pkg-{seq}"));
        assert_eq!(
            before, connected_thread,
            "package {seq} moved before yield: expected {connected_thread:?}, got {before:?}"
        );
        assert_eq!(
            after, connected_thread,
            "package {seq} moved after yield: expected {connected_thread:?}, got {after:?}"
        );
    }

    drop(client);
    let closed_thread = timeout(WAIT, closed_rx.recv()).await.unwrap().unwrap();

    assert_eq!(closed_thread, connected_thread);

    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

async fn check_cross_worker_broadcast(handoff: WorkerHandoff) {
    let pool = WorkerPool::new(3).unwrap();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .worker_handoff(handoff)
            .on_package(async |session, package| {
                if package.text == "WHO" {
                    session
                        .send(format!("{}\r\n", current_thread_name()))
                        .await?;
                    return Ok(());
                }

                let message = format!("bcast:{}\r\n", package.text);
                for target in session.server().sessions().all() {
                    let _ = target.send(&message).await;
                }

                Ok(())
            }),
    );

    let mut clients = Vec::with_capacity(6);
    let mut workers = Vec::with_capacity(6);
    for _ in 0..6 {
        let mut client = Client::connect(address).await;
        client.send(b"WHO\r\n").await;
        let worker = client.line().await;
        assert!(
            is_worker_thread(&worker),
            "expected session on a worker thread, got {worker:?}"
        );
        workers.push(worker);
        clients.push(client);
    }

    let distinct: HashSet<&str> = workers.iter().map(String::as_str).collect();
    assert_eq!(
        distinct.len(),
        3,
        "expected clients spread across all 3 workers: {workers:?}"
    );

    clients[0].send(b"from-first\r\n").await;
    for (index, client) in clients.iter_mut().enumerate() {
        assert_eq!(
            client.line().await,
            "bcast:from-first",
            "client {index} on {} missed broadcast from {}",
            workers[index],
            workers[0]
        );
    }

    clients[1].send(b"from-second\r\n").await;
    for (index, client) in clients.iter_mut().enumerate() {
        assert_eq!(
            client.line().await,
            "bcast:from-second",
            "client {index} on {} missed broadcast from {}",
            workers[index],
            workers[1]
        );
    }

    drop(clients);
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broadcast_reaches_sessions_on_other_workers_enter() {
    check_cross_worker_broadcast(WorkerHandoff::Enter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broadcast_reaches_sessions_on_other_workers_reregister() {
    check_cross_worker_broadcast(WorkerHandoff::Reregister).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn targeted_send_by_session_id_reaches_session_on_another_worker() {
    let pool = WorkerPool::new(2).unwrap();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .on_package(async |session, package| {
                if package.text == "ID" {
                    session
                        .send(format!("{} {}\r\n", session.id(), current_thread_name()))
                        .await?;
                    return Ok(());
                }

                if let Some(rest) = package.text.strip_prefix("TO ") {
                    let (target_id, body) = rest.split_once(' ').expect("TO <id> <body>");
                    let target_id: u64 = target_id.parse().unwrap();
                    let target = session
                        .server()
                        .sessions()
                        .get(target_id)
                        .expect("target session must exist in container");
                    target
                        .send(format!("from {}:{body}\r\n", session.id()))
                        .await?;
                    session.send("sent\r\n").await?;
                }

                Ok(())
            }),
    );

    let mut first = Client::connect(address).await;
    first.send(b"ID\r\n").await;
    let first_line = first.line().await;
    let (first_id, first_worker) = first_line.split_once(' ').unwrap();
    let first_id: u64 = first_id.parse().unwrap();

    let mut second = Client::connect(address).await;
    second.send(b"ID\r\n").await;
    let second_line = second.line().await;
    let (second_id, second_worker) = second_line.split_once(' ').unwrap();
    let second_id: u64 = second_id.parse().unwrap();

    assert!(
        is_worker_thread(first_worker),
        "expected first session on a worker thread, got {first_worker:?}"
    );
    assert!(
        is_worker_thread(second_worker),
        "expected second session on a worker thread, got {second_worker:?}"
    );
    assert_ne!(
        first_worker, second_worker,
        "sessions should be on different workers"
    );

    first.send(format!("TO {second_id} hello-two\r\n")).await;
    assert_eq!(first.line().await, "sent");
    assert_eq!(second.line().await, format!("from {first_id}:hello-two"));

    second.send(format!("TO {first_id} hello-one\r\n")).await;
    assert_eq!(second.line().await, "sent");
    assert_eq!(first.line().await, format!("from {second_id}:hello-one"));

    drop((first, second));
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_connections_counts_across_workers() {
    let pool = WorkerPool::new(2).unwrap();
    let (connected_tx, mut connected_rx) = mpsc::unbounded_channel();
    let (closed_tx, mut closed_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        worker_echo_builder(pool.clone(), WorkerHandoff::Enter)
            .configure(|options| options.max_connections = Some(2))
            .on_connected(move |session| {
                let connected_tx = connected_tx.clone();
                async move {
                    let _ = connected_tx.send((session.id(), current_thread_name()));
                }
            })
            .on_closed(move |session, _| {
                let closed_tx = closed_tx.clone();
                async move {
                    let _ = closed_tx.send(session.id());
                }
            }),
    );

    let mut first = Client::connect(address).await;
    first.send(b"one\r\n").await;
    let first_reply = first.line().await;
    let (_, first_worker) = split_tagged_reply(&first_reply);

    let mut second = Client::connect(address).await;
    second.send(b"two\r\n").await;
    let second_reply = second.line().await;
    let (_, second_worker) = split_tagged_reply(&second_reply);

    for _ in 0..2 {
        timeout(WAIT, connected_rx.recv()).await.unwrap().unwrap();
    }

    assert!(
        is_worker_thread(first_worker),
        "expected first session on a worker thread, got {first_worker:?}"
    );
    assert!(
        is_worker_thread(second_worker),
        "expected second session on a worker thread, got {second_worker:?}"
    );
    assert_ne!(
        first_worker, second_worker,
        "first two sessions should occupy both workers"
    );
    assert_eq!(server.info().session_count(), 2);

    // The third connection must wait until one of the existing sessions closes.
    let mut third = Client::connect(address).await;
    third.send(b"three\r\n").await;

    first.send(b"alive\r\n").await;
    assert_eq!(first.line().await, format!("alive:{first_worker}"));
    assert!(
        timeout(Duration::from_millis(100), connected_rx.recv())
            .await
            .is_err(),
        "third connection was admitted while at max_connections"
    );
    assert_eq!(server.info().session_count(), 2);

    drop(second);
    timeout(WAIT, closed_rx.recv()).await.unwrap().unwrap();

    let (_, third_connected_worker) = timeout(WAIT, connected_rx.recv()).await.unwrap().unwrap();
    let third_reply = third.line().await;
    let (third_payload, third_worker) = split_tagged_reply(&third_reply);

    assert_eq!(third_payload, "three");
    assert!(
        is_worker_thread(third_worker),
        "expected third session on a worker thread, got {third_worker:?}"
    );
    assert_eq!(third_connected_worker, third_worker);
    assert_eq!(server.info().session_count(), 2);

    drop((first, third));
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_ids_are_unique_across_workers() {
    let pool = WorkerPool::new(4).unwrap();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .on_package(async |session, _| {
                session
                    .send(format!("{} {}\r\n", session.id(), current_thread_name()))
                    .await?;
                Ok(())
            }),
    );

    let count = 40;
    let mut handles = Vec::with_capacity(count);
    for _ in 0..count {
        handles.push(tokio::spawn(async move {
            let mut client = Client::connect(address).await;
            client.send(b"id\r\n").await;
            let line = client.line().await;
            let (id, worker) = line.split_once(' ').unwrap();
            let id: u64 = id.parse().unwrap();
            (id, worker.to_owned(), client)
        }));
    }

    let mut ids = HashSet::with_capacity(count);
    let mut workers = HashSet::new();
    let mut clients = Vec::with_capacity(count);
    for handle in handles {
        let (id, worker, client) = timeout(WAIT, handle).await.unwrap().unwrap();
        assert!(
            is_worker_thread(&worker),
            "expected session {id} on a worker thread, got {worker:?}"
        );
        ids.insert(id);
        workers.insert(worker);
        clients.push(client);
    }

    assert_eq!(
        ids.len(),
        count,
        "session ids must be unique across workers"
    );
    assert_eq!(
        workers.len(),
        4,
        "expected all 4 workers to serve sessions: {workers:?}"
    );

    drop(clients);
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

struct TrackedState {
    events: mpsc::UnboundedSender<(u64, &'static str, String)>,
}

impl SessionState for TrackedState {
    async fn on_connected(session: &Session<Self>) {
        let _ = session
            .events
            .send((session.id(), "state_on_connected", current_thread_name()));
    }

    async fn on_closed(session: &Session<Self>, _reason: CloseReason) {
        let _ = session
            .events
            .send((session.id(), "state_on_closed", current_thread_name()));
    }
}

struct ThreadRecordingMiddleware {
    server_events: mpsc::UnboundedSender<(&'static str, String)>,
    session_events: mpsc::UnboundedSender<(u64, &'static str, String)>,
}

impl Middleware<TrackedState> for ThreadRecordingMiddleware {
    fn start(&self, _server: &ServerInfo<TrackedState>) -> Result<(), BoxError> {
        let _ = self
            .server_events
            .send(("middleware_start", current_thread_name()));
        Ok(())
    }

    fn shutdown(&self, _server: &ServerInfo<TrackedState>) {
        let _ = self
            .server_events
            .send(("middleware_shutdown", current_thread_name()));
    }

    async fn register_session(&self, session: &Session<TrackedState>) -> bool {
        let _ = self
            .session_events
            .send((session.id(), "register_session", current_thread_name()));
        true
    }

    async fn unregister_session(&self, session: &Session<TrackedState>) {
        let _ =
            self.session_events
                .send((session.id(), "unregister_session", current_thread_name()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lifecycle_hooks_and_middleware_run_on_expected_threads() {
    let pool = WorkerPool::new(3).unwrap();
    let (server_tx, mut server_rx) = mpsc::unbounded_channel();
    let (session_tx, mut session_rx) = mpsc::unbounded_channel();
    let state_tx = session_tx.clone();
    let connected_tx = session_tx.clone();
    let closed_tx = session_tx.clone();
    let package_tx = session_tx.clone();
    let started_tx = server_tx.clone();
    let shutdown_tx = server_tx.clone();
    let server = Server::builder(LineFilter::default)
        .session_with(move |_| TrackedState {
            events: state_tx.clone(),
        })
        .worker_pool(pool.clone())
        .middleware(ThreadRecordingMiddleware {
            server_events: server_tx,
            session_events: session_tx,
        })
        .on_started(move |_| {
            let started_tx = started_tx.clone();
            async move {
                let _ = started_tx.send(("on_started", current_thread_name()));
            }
        })
        .on_shutdown(move |_| {
            let shutdown_tx = shutdown_tx.clone();
            async move {
                let _ = shutdown_tx.send(("on_shutdown", current_thread_name()));
            }
        })
        .on_connected(move |session| {
            let connected_tx = connected_tx.clone();
            async move {
                let _ = connected_tx.send((session.id(), "on_connected", current_thread_name()));
            }
        })
        .on_closed(move |session, _| {
            let closed_tx = closed_tx.clone();
            async move {
                let _ = closed_tx.send((session.id(), "on_closed", current_thread_name()));
            }
        })
        .on_package(move |session, package| {
            let package_tx = package_tx.clone();
            async move {
                let _ = package_tx.send((session.id(), "on_package", current_thread_name()));
                session.send(format!("{}\r\n", package.text)).await?;
                Ok(())
            }
        })
        .listen("127.0.0.1:0")
        .build()
        .unwrap();

    let address = timeout(WAIT, server.start_async()).await.unwrap().unwrap()[0]
        .tcp()
        .unwrap();
    let mut clients = Vec::with_capacity(3);
    for index in 0..3 {
        let mut client = Client::connect(address).await;
        client.send(format!("hi-{index}\r\n")).await;
        assert_eq!(client.line().await, format!("hi-{index}"));
        clients.push(client);
    }

    drop(clients);
    timeout(WAIT, server.shutdown()).await.unwrap();

    let mut server_hooks = HashMap::new();
    while let Ok((hook, thread)) = server_rx.try_recv() {
        assert!(
            server_hooks.insert(hook, thread).is_none(),
            "duplicate server hook {hook}"
        );
    }

    for hook in [
        "middleware_start",
        "on_started",
        "middleware_shutdown",
        "on_shutdown",
    ] {
        let thread = server_hooks
            .get(hook)
            .unwrap_or_else(|| panic!("missing server hook {hook}"));
        assert!(
            !is_worker_thread(thread),
            "server hook {hook} must not run on a worker thread, got {thread:?}"
        );
    }

    let mut per_session: HashMap<u64, HashMap<&'static str, String>> = HashMap::new();
    while let Ok((session_id, hook, thread)) = session_rx.try_recv() {
        let previous = per_session
            .entry(session_id)
            .or_default()
            .insert(hook, thread);
        assert!(
            previous.is_none(),
            "duplicate session hook {hook} for session {session_id}"
        );
    }

    assert_eq!(per_session.len(), 3, "expected 3 sessions: {per_session:?}");
    let mut workers_used = HashSet::new();
    for (session_id, hooks) in &per_session {
        let expected_hooks = [
            "register_session",
            "state_on_connected",
            "on_connected",
            "on_package",
            "unregister_session",
            "state_on_closed",
            "on_closed",
        ];
        let mut session_thread: Option<&str> = None;
        for hook in expected_hooks {
            let thread = hooks
                .get(hook)
                .unwrap_or_else(|| panic!("missing hook {hook} for session {session_id}"));
            assert!(
                is_worker_thread(thread),
                "hook {hook} for session {session_id} must run on a worker thread, got {thread:?}"
            );
            match session_thread {
                None => session_thread = Some(thread),
                Some(expected) => assert_eq!(
                    thread, expected,
                    "hook {hook} for session {session_id} ran on {thread:?}, expected {expected:?}"
                ),
            }
        }

        workers_used.insert(session_thread.unwrap().to_owned());
    }

    assert_eq!(
        workers_used.len(),
        3,
        "expected sessions across all 3 workers: {workers_used:?}"
    );

    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_closes_all_worker_sessions_and_leaves_pool_reusable() {
    let pool = WorkerPool::new(3).unwrap();
    let (builder, mut reasons) =
        track_close_reasons(worker_echo_builder(pool.clone(), WorkerHandoff::Enter));
    let (first, first_address) = start(builder);

    let mut clients = Vec::with_capacity(6);
    let mut first_workers = HashSet::new();
    for index in 0..6 {
        let mut client = Client::connect(first_address).await;
        client.send(format!("first-{index}\r\n")).await;
        let reply = client.line().await;
        let (payload, worker) = split_tagged_reply(&reply);
        assert_eq!(payload, format!("first-{index}"));
        assert!(
            is_worker_thread(worker),
            "expected first server session on a worker thread, got {worker:?}"
        );
        first_workers.insert(worker.to_owned());
        clients.push(client);
    }

    assert_eq!(first_workers.len(), 3);

    timeout(WAIT, first.shutdown())
        .await
        .expect("first server shutdown timed out");
    for client in &mut clients {
        client.expect_closed().await;
    }

    for _ in 0..6 {
        assert_eq!(next_reason(&mut reasons).await, CloseReason::ServerShutdown);
    }

    assert_eq!(first.info().session_count(), 0);
    assert!(!pool.is_failed());

    // The pool was not closed by the first server and can serve a second server.
    let (second, second_address) = start(worker_echo_builder(pool.clone(), WorkerHandoff::Enter));
    let mut second_workers = HashSet::new();
    for index in 0..3 {
        let mut client = Client::connect(second_address).await;
        client.send(format!("second-{index}\r\n")).await;
        let reply = client.line().await;
        let (payload, worker) = split_tagged_reply(&reply);
        assert_eq!(payload, format!("second-{index}"));
        assert!(
            is_worker_thread(worker),
            "expected second server session on a worker thread, got {worker:?}"
        );
        second_workers.insert(worker.to_owned());
    }

    assert_eq!(second_workers.len(), 3);

    timeout(WAIT, second.shutdown())
        .await
        .expect("second server shutdown timed out");
    timeout(WAIT, pool.shutdown())
        .await
        .expect("pool shutdown hung after servers finished shutting down")
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_servers_share_one_pool_independently() {
    let pool = WorkerPool::new(3).unwrap();
    let make_server = |tag: &'static str, pool: WorkerPool| {
        start(
            Server::builder(LineFilter::default)
                .worker_pool(pool)
                .on_package(move |session, package| async move {
                    session
                        .send(format!(
                            "{tag}:{}:{}\r\n",
                            package.text,
                            current_thread_name()
                        ))
                        .await?;
                    Ok(())
                }),
        )
    };
    let (server_a, addr_a) = make_server("A", pool.clone());
    let (server_b, addr_b) = make_server("B", pool.clone());
    assert_ne!(addr_a, addr_b);

    let mut clients_a = Vec::with_capacity(3);
    let mut clients_b = Vec::with_capacity(3);
    for index in 0..3 {
        let mut a = Client::connect(addr_a).await;
        a.send(format!("a-{index}\r\n")).await;
        let reply_a = a.line().await;
        let (prefix_a, worker_a) = reply_a.rsplit_once(':').unwrap();
        assert_eq!(prefix_a, format!("A:a-{index}"));
        assert!(
            is_worker_thread(worker_a),
            "expected server A session on a worker thread, got {worker_a:?}"
        );
        clients_a.push(a);

        let mut b = Client::connect(addr_b).await;
        b.send(format!("b-{index}\r\n")).await;
        let reply_b = b.line().await;
        let (prefix_b, worker_b) = reply_b.rsplit_once(':').unwrap();
        assert_eq!(prefix_b, format!("B:b-{index}"));
        assert!(
            is_worker_thread(worker_b),
            "expected server B session on a worker thread, got {worker_b:?}"
        );
        clients_b.push(b);
    }

    assert_eq!(server_a.info().session_count(), 3);
    assert_eq!(server_b.info().session_count(), 3);

    timeout(WAIT, server_a.shutdown()).await.unwrap();
    for client in &mut clients_a {
        client.expect_closed().await;
    }

    // Existing sessions on server B keep working after server A has shut down.
    for (index, client) in clients_b.iter_mut().enumerate() {
        client.send(format!("still-{index}\r\n")).await;
        let reply = client.line().await;
        let (prefix, worker) = reply.rsplit_once(':').unwrap();
        assert_eq!(prefix, format!("B:still-{index}"));
        assert!(
            is_worker_thread(worker),
            "expected server B session on a worker thread after A shut down, got {worker:?}"
        );
    }

    // New connections on server B continue to be served on workers too.
    let mut fresh_b = Client::connect(addr_b).await;
    fresh_b.send(b"fresh\r\n").await;
    let reply = fresh_b.line().await;
    let (prefix, worker) = reply.rsplit_once(':').unwrap();

    assert_eq!(prefix, "B:fresh");
    assert!(
        is_worker_thread(worker),
        "expected new server B session on a worker thread, got {worker:?}"
    );
    assert_eq!(server_b.info().session_count(), 4);

    drop((clients_a, clients_b, fresh_b));
    timeout(WAIT, server_b.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

async fn check_detach_survives_shutdown_and_pool_drop(
    handoff: WorkerHandoff,
    use_into_stream: bool,
) {
    let pool = WorkerPool::new(2).unwrap();
    let (detached_tx, mut detached_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .worker_handoff(handoff)
            .on_package(move |session, package| {
                let detached_tx = detached_tx.clone();
                async move {
                    if package.text != "RAW" {
                        return Ok(());
                    }

                    let worker = current_thread_name();
                    session.send("switching\r\n").await?;
                    let detaching = session.detach()?;
                    let _ = detached_tx.send((worker, detaching));
                    Ok(())
                }
            }),
    );

    let mut client = Client::connect(address).await;
    if use_into_stream {
        client.send(b"RAW\r\npre").await;
    } else {
        client.send(b"RAW\r\n").await;
    }

    assert_eq!(client.line().await, "switching");

    let (worker, detaching) = timeout(WAIT, detached_rx.recv()).await.unwrap().unwrap();
    assert!(
        is_worker_thread(&worker),
        "expected detaching session on a worker thread, got {worker:?}"
    );

    let detached = timeout(WAIT, detaching)
        .await
        .expect("detach timed out")
        .expect("detach returned None");

    timeout(WAIT, server.shutdown())
        .await
        .expect("server shutdown timed out");
    assert_eq!(server.status(), ServerStatus::Stopped);

    // Drop both the server (which owns its WorkerPool clone) and our own handle so no
    // WorkerPool handle remains anywhere.
    drop(server);
    drop(pool);

    if use_into_stream {
        let mut stream = detached.into_stream();
        let mut prefix = [0u8; 3];
        timeout(WAIT, stream.read_exact(&mut prefix))
            .await
            .expect("detached stream timed out reading buffered prefix")
            .unwrap();
        assert_eq!(&prefix, b"pre");

        let detached_side = async {
            for round in 0..4u8 {
                let expected = format!("ping-{round}\r\n");
                let mut buf = vec![0u8; expected.len()];
                timeout(WAIT, stream.read_exact(&mut buf))
                    .await
                    .expect("detached stream read timed out")
                    .unwrap();
                assert_eq!(buf, expected.as_bytes());
                let reply = format!("pong-{round}\r\n");
                timeout(WAIT, stream.write_all(reply.as_bytes()))
                    .await
                    .expect("detached stream write timed out")
                    .unwrap();
                timeout(WAIT, stream.flush())
                    .await
                    .expect("detached stream flush timed out")
                    .unwrap();
            }

            timeout(WAIT, stream.shutdown()).await.unwrap().unwrap();
            drop(stream);
        };
        let client_side = async {
            for round in 0..4u8 {
                // Pause so the detached stream parks waiting for a new readiness event.
                tokio::time::sleep(Duration::from_millis(40)).await;
                client.send(format!("ping-{round}\r\n")).await;
                assert_eq!(client.line().await, format!("pong-{round}"));
            }

            client.expect_closed().await;
        };
        tokio::join!(detached_side, client_side);
    } else {
        let Detached {
            mut reader,
            mut writer,
            buffered,
        } = detached;
        assert!(
            buffered.is_empty(),
            "unexpected buffered bytes: {buffered:?}"
        );

        let detached_side = async {
            for round in 0..4u8 {
                let expected = format!("ping-{round}\r\n");
                let mut buf = vec![0u8; expected.len()];
                timeout(WAIT, reader.read_exact(&mut buf))
                    .await
                    .expect("detached reader timed out")
                    .unwrap();
                assert_eq!(buf, expected.as_bytes());
                let reply = format!("pong-{round}\r\n");
                timeout(WAIT, writer.write_all(reply.as_bytes()))
                    .await
                    .expect("detached writer timed out")
                    .unwrap();
                timeout(WAIT, writer.flush())
                    .await
                    .expect("detached writer flush timed out")
                    .unwrap();
            }

            // Shutting down and dropping the writer leaves the reader half alive until it is
            // dropped too.
            timeout(WAIT, writer.shutdown()).await.unwrap().unwrap();
            drop(writer);
            let expected_tail = b"after-writer-drop\r\n";
            let mut tail = vec![0u8; expected_tail.len()];
            timeout(WAIT, reader.read_exact(&mut tail))
                .await
                .expect("detached reader timed out after writer drop")
                .unwrap();
            assert_eq!(tail, expected_tail);
            drop(reader);
        };
        let client_side = async {
            for round in 0..4u8 {
                // Pause so the detached reader parks waiting for a new readiness event.
                tokio::time::sleep(Duration::from_millis(40)).await;
                client.send(format!("ping-{round}\r\n")).await;
                assert_eq!(client.line().await, format!("pong-{round}"));
            }

            client.expect_closed().await;
            tokio::time::sleep(Duration::from_millis(40)).await;
            client.send(b"after-writer-drop\r\n").await;
        };
        tokio::join!(detached_side, client_side);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn detach_halves_survive_server_shutdown_and_pool_drop_enter() {
    check_detach_survives_shutdown_and_pool_drop(WorkerHandoff::Enter, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn detach_halves_survive_server_shutdown_and_pool_drop_reregister() {
    check_detach_survives_shutdown_and_pool_drop(WorkerHandoff::Reregister, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn detach_into_stream_survives_server_shutdown_and_pool_drop_enter() {
    check_detach_survives_shutdown_and_pool_drop(WorkerHandoff::Enter, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn detach_into_stream_survives_server_shutdown_and_pool_drop_reregister() {
    check_detach_survives_shutdown_and_pool_drop(WorkerHandoff::Reregister, true).await;
}

struct CountingStartMiddleware(Arc<AtomicUsize>);

impl Middleware for CountingStartMiddleware {
    fn start(&self, _server: &ServerInfo) -> Result<(), BoxError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct NeverAcceptListener;

impl Listener for NeverAcceptListener {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other("never".into())
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        std::future::pending().await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closed_pool_prevents_server_start() {
    let pool = WorkerPool::new(2).unwrap();
    let middleware_started = Arc::new(AtomicUsize::new(0));
    let factory_called = Arc::new(AtomicUsize::new(0));
    let on_started_called = Arc::new(AtomicBool::new(false));
    let factory_counter = factory_called.clone();
    let started_flag = on_started_called.clone();
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .listener_factory(move || {
            factory_counter.fetch_add(1, Ordering::SeqCst);
            Ok(NeverAcceptListener)
        })
        .middleware(CountingStartMiddleware(middleware_started.clone()))
        .on_started(move |_| {
            let started_flag = started_flag.clone();
            async move {
                started_flag.store(true, Ordering::SeqCst);
            }
        })
        .build()
        .unwrap();

    pool.close();
    let first_attempt = server.start();

    assert!(
        matches!(
            first_attempt,
            Err(Error::WorkerPool(WorkerPoolError::Closed))
        ),
        "starting a server on a closed pool must fail, got {first_attempt:?}"
    );
    assert_eq!(server.status(), ServerStatus::Idle);
    assert_eq!(middleware_started.load(Ordering::SeqCst), 0);
    assert_eq!(factory_called.load(Ordering::SeqCst), 0);
    assert!(!on_started_called.load(Ordering::SeqCst));
    assert!(matches!(
        server.serve_connection(common::Stall, ConnectionInfo::default()),
        Err(Error::NotRunning)
    ));

    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
    let second_attempt = server.start();

    assert!(
        matches!(
            second_attempt,
            Err(Error::WorkerPool(WorkerPoolError::Closed))
        ),
        "starting a server on a shut-down pool must still fail, got {second_attempt:?}"
    );
    assert_eq!(server.status(), ServerStatus::Idle);
    assert_eq!(middleware_started.load(Ordering::SeqCst), 0);
    assert_eq!(factory_called.load(Ordering::SeqCst), 0);
    assert!(!on_started_called.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_pool_while_running_keeps_existing_sessions_alive() {
    let pool = WorkerPool::new(2).unwrap();
    let (server, address) = start(worker_echo_builder(pool.clone(), WorkerHandoff::Enter));

    let mut first = Client::connect(address).await;
    first.send(b"before-1\r\n").await;
    let first_reply = first.line().await;
    let (_, first_worker) = split_tagged_reply(&first_reply);

    let mut second = Client::connect(address).await;
    second.send(b"before-2\r\n").await;
    let second_reply = second.line().await;
    let (_, second_worker) = split_tagged_reply(&second_reply);

    assert!(
        is_worker_thread(first_worker),
        "expected first session on a worker thread, got {first_worker:?}"
    );
    assert!(
        is_worker_thread(second_worker),
        "expected second session on a worker thread, got {second_worker:?}"
    );
    assert_ne!(first_worker, second_worker);

    pool.close();
    let pool_for_shutdown = pool.clone();
    let pool_shutdown = tokio::spawn(async move { pool_for_shutdown.shutdown().await });

    // Existing sessions on both workers keep working after the pool is closed.
    for round in 0..5 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        first.send(format!("after-a-{round}\r\n")).await;
        assert_eq!(
            first.line().await,
            format!("after-a-{round}:{first_worker}")
        );

        second.send(format!("after-b-{round}\r\n")).await;
        assert_eq!(
            second.line().await,
            format!("after-b-{round}:{second_worker}")
        );
    }

    assert!(
        !pool_shutdown.is_finished(),
        "pool workers must stay alive while the server is still running"
    );

    timeout(WAIT, server.shutdown()).await.unwrap();
    first.expect_closed().await;
    second.expect_closed().await;

    timeout(WAIT, pool_shutdown)
        .await
        .expect("pool shutdown did not finish after server shutdown")
        .unwrap()
        .unwrap();
}

struct ChannelListener {
    label: &'static str,
    streams: mpsc::Receiver<BoxStream>,
    accept_threads: mpsc::UnboundedSender<String>,
}

impl Listener for ChannelListener {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other(self.label.into())
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        let stream = self.streams.recv().await;
        let _ = self.accept_threads.send(current_thread_name());
        Ok(stream.map(|stream| (stream, ConnectionInfo::default())))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serve_connection_and_custom_listeners_run_off_workers_and_share_container() {
    let pool = WorkerPool::new(2).unwrap();
    let (custom_tx, custom_rx) = mpsc::channel(4);
    let (factory_tx, factory_rx) = mpsc::channel(4);
    let factory_rx = Mutex::new(Some(factory_rx));
    let (accept_tx, mut accept_rx) = mpsc::unbounded_channel();
    let factory_accept_tx = accept_tx.clone();
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .listener(ChannelListener {
            label: "custom",
            streams: custom_rx,
            accept_threads: accept_tx,
        })
        .listener_factory(move || {
            let streams = factory_rx.lock().unwrap().take().unwrap();
            Ok(ChannelListener {
                label: "factory",
                streams,
                accept_threads: factory_accept_tx.clone(),
            })
        })
        .on_package(async |session, package| {
            if package.text == "WHO" {
                session
                    .send(format!("{}\r\n", current_thread_name()))
                    .await?;
                return Ok(());
            }

            let message = format!("bcast:{}\r\n", package.text);
            for target in session.server().sessions().all() {
                let _ = target.send(&message).await;
            }

            Ok(())
        })
        .build()
        .unwrap();
    let addresses = server.start().unwrap();
    let tcp_addr = addresses[0].tcp().unwrap();

    let mut tcp_client = Client::connect(tcp_addr).await;
    tcp_client.send(b"WHO\r\n").await;
    let tcp_thread = tcp_client.line().await;

    let (served_peer, served_stream) = tokio::io::duplex(1024);
    server
        .serve_connection(served_stream, ConnectionInfo::default())
        .unwrap();
    let (r, w) = tokio::io::split(served_peer);
    let mut served_client = Client::new(r, w);
    served_client.send(b"WHO\r\n").await;
    let served_thread = served_client.line().await;

    let (custom_peer, custom_stream) = tokio::io::duplex(1024);
    custom_tx
        .send(Box::new(custom_stream) as BoxStream)
        .await
        .unwrap();
    let (r, w) = tokio::io::split(custom_peer);
    let mut custom_client = Client::new(r, w);
    custom_client.send(b"WHO\r\n").await;
    let custom_thread = custom_client.line().await;

    let (factory_peer, factory_stream) = tokio::io::duplex(1024);
    factory_tx
        .send(Box::new(factory_stream) as BoxStream)
        .await
        .unwrap();
    let (r, w) = tokio::io::split(factory_peer);
    let mut factory_client = Client::new(r, w);
    factory_client.send(b"WHO\r\n").await;
    let factory_thread = factory_client.line().await;

    assert!(
        is_worker_thread(&tcp_thread),
        "expected TCP listener session on a worker thread, got {tcp_thread:?}"
    );
    assert!(
        !is_worker_thread(&served_thread),
        "serve_connection session must not run on a worker thread, got {served_thread:?}"
    );
    assert!(
        !is_worker_thread(&custom_thread),
        "custom Listener session must not run on a worker thread, got {custom_thread:?}"
    );
    assert!(
        !is_worker_thread(&factory_thread),
        "ListenerFactory session must not run on a worker thread, got {factory_thread:?}"
    );

    for _ in 0..2 {
        let accept_thread = timeout(WAIT, accept_rx.recv()).await.unwrap().unwrap();
        assert!(
            !is_worker_thread(&accept_thread),
            "custom accept loop must not run on a worker thread, got {accept_thread:?}"
        );
    }

    assert_eq!(server.info().session_count(), 4);

    // Broadcast from the worker session reaches every non-worker session.
    tcp_client.send(b"from-worker\r\n").await;
    assert_eq!(tcp_client.line().await, "bcast:from-worker");
    assert_eq!(served_client.line().await, "bcast:from-worker");
    assert_eq!(custom_client.line().await, "bcast:from-worker");
    assert_eq!(factory_client.line().await, "bcast:from-worker");

    // Broadcasts from serve_connection, custom Listener and ListenerFactory reach the worker session.
    served_client.send(b"from-serve-connection\r\n").await;
    assert_eq!(tcp_client.line().await, "bcast:from-serve-connection");
    assert_eq!(served_client.line().await, "bcast:from-serve-connection");
    assert_eq!(custom_client.line().await, "bcast:from-serve-connection");
    assert_eq!(factory_client.line().await, "bcast:from-serve-connection");

    custom_client.send(b"from-custom-listener\r\n").await;
    assert_eq!(tcp_client.line().await, "bcast:from-custom-listener");
    assert_eq!(served_client.line().await, "bcast:from-custom-listener");
    assert_eq!(custom_client.line().await, "bcast:from-custom-listener");
    assert_eq!(factory_client.line().await, "bcast:from-custom-listener");

    factory_client.send(b"from-listener-factory\r\n").await;
    assert_eq!(tcp_client.line().await, "bcast:from-listener-factory");
    assert_eq!(served_client.line().await, "bcast:from-listener-factory");
    assert_eq!(custom_client.line().await, "bcast:from-listener-factory");
    assert_eq!(factory_client.line().await, "bcast:from-listener-factory");

    drop((custom_tx, factory_tx));
    timeout(WAIT, server.shutdown()).await.unwrap();
    tcp_client.expect_closed().await;
    served_client.expect_closed().await;
    custom_client.expect_closed().await;
    factory_client.expect_closed().await;
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serve_connection_with_handshake_runs_off_workers() {
    let pool = WorkerPool::new(2).unwrap();
    let (connected_tx, mut connected_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .require_handshake()
            .on_connected(move |session| {
                let connected_tx = connected_tx.clone();
                async move {
                    let _ = connected_tx.send(session.id());
                }
            })
            .on_package(async |session, package| {
                if !session.is_handshake_complete() {
                    session.complete_handshake();
                    session
                        .send(format!("hs:{}:{}\r\n", package.text, current_thread_name()))
                        .await?;
                    return Ok(());
                }

                let message = format!("bcast:{}\r\n", package.text);
                for target in session.server().sessions().all() {
                    let _ = target.send(&message).await;
                }

                Ok(())
            }),
    );

    let mut tcp_client = Client::connect(address).await;
    tcp_client.send(b"tcp-hello\r\n").await;
    let tcp_hs = tcp_client.line().await;
    let (tcp_prefix, tcp_thread) = tcp_hs.rsplit_once(':').unwrap();

    let (peer, stream) = tokio::io::duplex(1024);
    server
        .serve_connection_with_handshake(
            stream,
            ConnectionInfo::default(),
            TextPackage {
                text: "pre-decoded".into(),
            },
            LineFilter::default(),
            BytesMut::new(),
        )
        .unwrap();
    let (r, w) = tokio::io::split(peer);
    let mut handed_client = Client::new(r, w);
    let handed_hs = handed_client.line().await;
    let (handed_prefix, handed_thread) = handed_hs.rsplit_once(':').unwrap();

    for _ in 0..2 {
        timeout(WAIT, connected_rx.recv()).await.unwrap().unwrap();
    }

    assert_eq!(tcp_prefix, "hs:tcp-hello");
    assert!(
        is_worker_thread(tcp_thread),
        "expected TCP session on a worker thread, got {tcp_thread:?}"
    );
    assert_eq!(handed_prefix, "hs:pre-decoded");
    assert!(
        !is_worker_thread(handed_thread),
        "serve_connection_with_handshake must not run on a worker thread, got {handed_thread:?}"
    );
    assert_eq!(server.info().session_count(), 2);

    tcp_client.send(b"hello-both\r\n").await;
    assert_eq!(tcp_client.line().await, "bcast:hello-both");
    assert_eq!(handed_client.line().await, "bcast:hello-both");

    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[cfg(unix)]
struct TempSocketPath(std::path::PathBuf);

#[cfg(unix)]
impl TempSocketPath {
    fn new(label: &str) -> Self {
        // A socket path holds about 100 bytes and the temporary directory may use half of them.
        let path = std::env::temp_dir().join(format!("ss-wp-{}-{label}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

#[cfg(unix)]
impl Drop for TempSocketPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(unix)]
async fn check_unix_listener_runs_on_workers(handoff: WorkerHandoff, label: &str) {
    let socket_path = TempSocketPath::new(label);
    let pool = WorkerPool::new(3).unwrap();
    let server = worker_echo_builder(pool.clone(), handoff)
        .listen_unix(socket_path.path())
        .build()
        .unwrap();
    let addresses = server.start().unwrap();
    assert_eq!(addresses, [ListenAddr::Unix(socket_path.path().to_owned())]);

    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut clients = Vec::with_capacity(6);
    for index in 0..6 {
        let stream = tokio::net::UnixStream::connect(socket_path.path())
            .await
            .unwrap();
        let (reader, writer) = stream.into_split();
        let mut client = Client::new(reader, writer);
        client.send(format!("unix-{index}\r\n")).await;
        let reply = client.line().await;
        let (payload, worker) = split_tagged_reply(&reply);
        assert_eq!(payload, format!("unix-{index}"));
        assert!(
            is_worker_thread(worker),
            "expected Unix session {index} on a worker thread, got {worker:?}"
        );
        *counts.entry(worker.to_owned()).or_default() += 1;
        clients.push(client);
    }

    assert_eq!(counts.len(), 3, "expected all 3 workers used: {counts:?}");
    for worker_index in 0..3 {
        let name = format!("{WORKER_PREFIX}{worker_index}");
        assert_eq!(
            counts.get(&name).copied(),
            Some(2),
            "worker {name} should receive 2 Unix sessions: {counts:?}"
        );
    }

    timeout(WAIT, server.shutdown()).await.unwrap();
    for client in &mut clients {
        client.expect_closed().await;
    }

    assert!(
        !socket_path.path().exists(),
        "Unix socket file should be removed on shutdown"
    );
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unix_listener_sessions_run_on_workers_enter() {
    check_unix_listener_runs_on_workers(WorkerHandoff::Enter, "enter").await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unix_listener_sessions_run_on_workers_reregister() {
    check_unix_listener_runs_on_workers(WorkerHandoff::Reregister, "rereg").await;
}

struct RecordingBannerLayer {
    banner: &'static str,
    threads: mpsc::UnboundedSender<String>,
}

impl StreamLayer for RecordingBannerLayer {
    async fn wrap(
        &self,
        mut stream: BoxStream,
        _connection: &ConnectionInfo,
    ) -> io::Result<BoxStream> {
        let _ = self.threads.send(current_thread_name());
        stream
            .write_all(format!("{}\r\n", self.banner).as_bytes())
            .await?;
        Ok(stream)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_layer_runs_with_sessions_on_workers() {
    let pool = WorkerPool::new(3).unwrap();
    let (layer_tx, mut layer_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        worker_echo_builder(pool.clone(), WorkerHandoff::Enter).stream_layer(
            RecordingBannerLayer {
                banner: "welcome-layer",
                threads: layer_tx,
            },
        ),
    );

    let mut workers = HashSet::new();
    for index in 0..3 {
        let mut client = Client::connect(address).await;
        assert_eq!(client.line().await, "welcome-layer");
        client.send(format!("layered-{index}\r\n")).await;
        let reply = client.line().await;
        let (payload, handler_thread) = split_tagged_reply(&reply);
        let layer_thread = timeout(WAIT, layer_rx.recv()).await.unwrap().unwrap();
        assert_eq!(payload, format!("layered-{index}"));
        assert!(
            is_worker_thread(handler_thread),
            "expected layered session on a worker thread, got {handler_thread:?}"
        );
        assert_eq!(
            layer_thread, handler_thread,
            "stream layer wrap should run on the same worker as the session"
        );
        workers.insert(handler_thread.to_owned());
    }

    assert_eq!(workers.len(), 3, "expected all 3 workers used: {workers:?}");

    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connection_factory_runs_with_sessions_on_workers() {
    let pool = WorkerPool::new(3).unwrap();
    let (factory_tx, mut factory_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        worker_echo_builder(pool.clone(), WorkerHandoff::Enter).connection_factory(
            move |stream: BoxStream, _: &ConnectionInfo| {
                let factory_tx = factory_tx.clone();
                async move {
                    let _ = factory_tx.send(current_thread_name());
                    Ok(ConnectionParts::from_stream(stream))
                }
            },
        ),
    );

    let mut workers = HashSet::new();
    for index in 0..3 {
        let mut client = Client::connect(address).await;
        client.send(format!("factory-{index}\r\n")).await;
        let reply = client.line().await;
        let (payload, handler_thread) = split_tagged_reply(&reply);
        let factory_thread = timeout(WAIT, factory_rx.recv()).await.unwrap().unwrap();
        assert_eq!(payload, format!("factory-{index}"));
        assert!(
            is_worker_thread(handler_thread),
            "expected connection_factory session on a worker thread, got {handler_thread:?}"
        );
        assert_eq!(
            factory_thread, handler_thread,
            "connection_factory should run on the same worker as the session"
        );
        workers.insert(handler_thread.to_owned());
    }

    assert_eq!(workers.len(), 3, "expected all 3 workers used: {workers:?}");

    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn proxy_protocol_sessions_run_on_workers() {
    let pool = WorkerPool::new(2).unwrap();
    let listener = ListenOptions {
        proxy_protocol: true,
        ..ListenOptions::new("127.0.0.1:0")
    };
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .on_package(async |session, package| {
            let version = session.proxy_info().map_or(0, |info| info.version());
            session
                .send(format!(
                    "{} v{version} {} {}\r\n",
                    session.remote_addr(),
                    package.text,
                    current_thread_name()
                ))
                .await?;
            Ok(())
        })
        .configure(move |options| options.listeners.push(listener))
        .build()
        .unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();

    let mut first = Client::connect(address).await;
    first
        .send(b"PROXY TCP4 203.0.113.7 192.0.2.1 51000 4040\r\nhello-1\r\n")
        .await;
    let first_reply = first.line().await;
    let (first_prefix, first_worker) = first_reply.rsplit_once(' ').unwrap();

    let mut second = Client::connect(address).await;
    second
        .send(b"PROXY TCP4 203.0.113.8 192.0.2.1 51001 4040\r\nhello-2\r\n")
        .await;
    let second_reply = second.line().await;
    let (second_prefix, second_worker) = second_reply.rsplit_once(' ').unwrap();

    assert_eq!(first_prefix, "203.0.113.7:51000 v1 hello-1");
    assert!(
        is_worker_thread(first_worker),
        "expected first proxied session on a worker thread, got {first_worker:?}"
    );
    assert_eq!(second_prefix, "203.0.113.8:51001 v1 hello-2");
    assert!(
        is_worker_thread(second_worker),
        "expected second proxied session on a worker thread, got {second_worker:?}"
    );
    assert_ne!(first_worker, second_worker);

    drop((first, second));
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

struct HandshakeMiddleware {
    registered: mpsc::UnboundedSender<(u64, String)>,
    unregistered: mpsc::UnboundedSender<(u64, String)>,
}

impl Middleware for HandshakeMiddleware {
    async fn register_session(&self, session: &Session) -> bool {
        let _ = self.registered.send((session.id(), current_thread_name()));
        true
    }

    async fn unregister_session(&self, session: &Session) {
        let _ = self
            .unregistered
            .send((session.id(), current_thread_name()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plain_handshake_timeout_closes_silent_connection_on_worker() {
    let pool = WorkerPool::new(2).unwrap();
    let limit = Duration::from_millis(200);
    let (connected_tx, mut connected_rx) = mpsc::unbounded_channel();
    let (reg_tx, mut reg_rx) = mpsc::unbounded_channel();
    let (unreg_tx, mut unreg_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .require_handshake()
            .configure(move |options| options.handshake_timeout = limit)
            .middleware(HandshakeMiddleware {
                registered: reg_tx,
                unregistered: unreg_tx,
            })
            .on_connected(move |session| {
                let connected_tx = connected_tx.clone();
                async move {
                    let _ = connected_tx.send(session.id());
                }
            })
            .on_package(async |session, package| {
                if !session.is_handshake_complete() {
                    if package.text == "hello" {
                        session.send("welcome\r\n").await?;
                        session.complete_handshake();
                    } else {
                        session.close(CloseReason::Rejected);
                    }

                    return Ok(());
                }

                session
                    .send(format!("{}:{}\r\n", package.text, current_thread_name()))
                    .await?;
                Ok(())
            }),
    );

    // First verify a valid handshake completes on a worker.
    let mut valid = Client::connect(address).await;
    valid.send(b"hello\r\nping\r\n").await;
    assert_eq!(valid.line().await, "welcome");
    let reply = valid.line().await;
    let (payload, valid_worker) = split_tagged_reply(&reply);
    let valid_connected_id = timeout(WAIT, connected_rx.recv()).await.unwrap().unwrap();
    let (valid_reg_id, valid_reg_thread) = timeout(WAIT, reg_rx.recv()).await.unwrap().unwrap();

    assert_eq!(payload, "ping");
    assert_eq!(valid_reg_id, valid_connected_id);
    assert!(
        is_worker_thread(valid_worker),
        "expected valid session on a worker thread, got {valid_worker:?}"
    );
    assert_eq!(valid_reg_thread, valid_worker);

    // A silent connection must time out on its worker without connecting.
    let started = Instant::now();
    let mut silent = TcpStream::connect(address).await.unwrap();
    let mut rest = Vec::new();
    let _ = timeout(WAIT, silent.read_to_end(&mut rest))
        .await
        .expect("silent connection was not closed by handshake_timeout");
    let elapsed = started.elapsed();

    let (silent_reg_id, silent_reg_thread) = timeout(WAIT, reg_rx.recv()).await.unwrap().unwrap();
    let (silent_unreg_id, silent_unreg_thread) =
        timeout(WAIT, unreg_rx.recv()).await.unwrap().unwrap();

    assert!(elapsed >= limit, "closed too early: {elapsed:?}");
    assert_eq!(silent_reg_id, silent_unreg_id);
    assert!(
        is_worker_thread(&silent_reg_thread),
        "expected silent handshake to run on a worker thread, got {silent_reg_thread:?}"
    );
    assert_eq!(silent_unreg_thread, silent_reg_thread);
    assert!(
        connected_rx.try_recv().is_err(),
        "timed-out handshake must not trigger on_connected"
    );

    drop(valid);
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_accepting_keeps_existing_worker_sessions_alive() {
    let pool = WorkerPool::new(2).unwrap();
    let (server, address) = start(worker_echo_builder(pool.clone(), WorkerHandoff::Enter));

    let mut first = Client::connect(address).await;
    first.send(b"one\r\n").await;
    let first_reply = first.line().await;
    let (_, first_worker) = split_tagged_reply(&first_reply);

    let mut second = Client::connect(address).await;
    second.send(b"two\r\n").await;
    let second_reply = second.line().await;
    let (_, second_worker) = split_tagged_reply(&second_reply);

    assert!(
        is_worker_thread(first_worker),
        "expected first session on a worker thread, got {first_worker:?}"
    );
    assert!(
        is_worker_thread(second_worker),
        "expected second session on a worker thread, got {second_worker:?}"
    );
    assert_ne!(first_worker, second_worker);

    server.stop_accepting();
    timeout(WAIT, async {
        while let Ok(stream) = TcpStream::connect(address).await {
            drop(stream);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("listener did not stop accepting");

    assert_eq!(server.status(), ServerStatus::Draining);
    assert!(TcpStream::connect(address).await.is_err());

    first.send(b"still-one\r\n").await;
    assert_eq!(first.line().await, format!("still-one:{first_worker}"));
    second.send(b"still-two\r\n").await;
    assert_eq!(second.line().await, format!("still-two:{second_worker}"));

    timeout(WAIT, server.shutdown()).await.unwrap();
    first.expect_closed().await;
    second.expect_closed().await;
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_session_timeout_closes_idle_worker_session() {
    let pool = WorkerPool::new(2).unwrap();
    let (closed_tx, mut closed_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        worker_echo_builder(pool.clone(), WorkerHandoff::Enter)
            .configure(|options| {
                options.idle_session_timeout = Some(Duration::from_millis(250));
                options.clear_idle_session_interval = Duration::from_millis(50);
            })
            .on_closed(move |_, reason| {
                let closed_tx = closed_tx.clone();
                async move {
                    let _ = closed_tx.send((reason, current_thread_name()));
                }
            }),
    );

    let mut client = Client::connect(address).await;
    client.send(b"active\r\n").await;
    let reply = client.line().await;
    let (payload, worker) = split_tagged_reply(&reply);

    assert_eq!(payload, "active");
    assert!(
        is_worker_thread(worker),
        "expected session on a worker thread, got {worker:?}"
    );

    client.expect_closed().await;
    let (reason, close_thread) = timeout(WAIT, closed_rx.recv()).await.unwrap().unwrap();

    assert_eq!(reason, CloseReason::Timeout);
    assert_eq!(close_thread, worker);
    assert_eq!(server.info().session_count(), 0);

    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

struct ScanObservingStore {
    sessions: RwLock<HashMap<u64, Session>>,
    scan_threads: mpsc::UnboundedSender<String>,
}

impl SessionStore for ScanObservingStore {
    fn insert(&self, session: Session) -> bool {
        self.sessions.write().unwrap().insert(session.id(), session);
        true
    }

    fn remove(&self, session: &Session) {
        self.sessions.write().unwrap().remove(&session.id());
    }

    fn get(&self, id: u64) -> Option<Session> {
        self.sessions.read().unwrap().get(&id).cloned()
    }

    fn for_each(&self, f: &mut dyn FnMut(&Session)) {
        let _ = self.scan_threads.send(current_thread_name());
        self.sessions.read().unwrap().values().for_each(f);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_scan_runs_off_workers_while_closing_worker_sessions() {
    let pool = WorkerPool::new(2).unwrap();
    let (scan_tx, mut scan_rx) = mpsc::unbounded_channel();
    let (builder, mut reasons) = track_close_reasons(
        worker_echo_builder(pool.clone(), WorkerHandoff::Enter)
            .session_store(ScanObservingStore {
                sessions: RwLock::new(HashMap::new()),
                scan_threads: scan_tx,
            })
            .configure(|options| {
                options.idle_session_timeout = Some(Duration::from_millis(200));
                options.clear_idle_session_interval = Duration::from_millis(50);
            }),
    );
    let (server, address) = start(builder);

    let mut client = Client::connect(address).await;
    client.send(b"idle-me\r\n").await;
    let reply = client.line().await;
    let (_, worker) = split_tagged_reply(&reply);

    assert!(
        is_worker_thread(worker),
        "expected session on a worker thread, got {worker:?}"
    );

    client.expect_closed().await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::Timeout);

    let first_scan = timeout(WAIT, scan_rx.recv()).await.unwrap().unwrap();
    assert!(
        !is_worker_thread(&first_scan),
        "idle scan must not run on a worker thread, got {first_scan:?}"
    );
    while let Ok(scan_thread) = scan_rx.try_recv() {
        assert!(
            !is_worker_thread(&scan_thread),
            "idle scan must not run on a worker thread, got {scan_thread:?}"
        );
    }

    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn panicking_handler_isolates_failure_from_other_sessions_on_same_worker() {
    let pool = WorkerPool::new(1).unwrap();
    let (error_tx, mut error_rx) = mpsc::unbounded_channel();
    let (builder, mut reasons) = track_close_reasons(
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .on_package(async |session, package| {
                if package.text == "panic" {
                    panic!("worker handler exploded");
                }

                session
                    .send(format!("{}:{}\r\n", package.text, current_thread_name()))
                    .await?;
                Ok(())
            })
            .on_error(move |session, error| {
                let error_tx = error_tx.clone();
                async move {
                    let is_panicked = matches!(error, PackageError::Panicked(_));
                    let _ = error_tx.send((session.id(), current_thread_name(), is_panicked));
                    ErrorAction::Close
                }
            }),
    );
    let (server, address) = start(builder);

    let mut healthy = Client::connect(address).await;
    healthy.send(b"hello-healthy\r\n").await;
    let healthy_reply = healthy.line().await;
    let (_, healthy_worker) = split_tagged_reply(&healthy_reply);

    let mut panicking = Client::connect(address).await;
    panicking.send(b"hello-panicking\r\n").await;
    let panicking_reply = panicking.line().await;
    let (_, panicking_worker) = split_tagged_reply(&panicking_reply);

    assert!(
        is_worker_thread(healthy_worker),
        "expected healthy session on a worker thread, got {healthy_worker:?}"
    );
    assert_eq!(
        panicking_worker, healthy_worker,
        "both sessions must share the single worker"
    );

    panicking.send(b"panic\r\n").await;
    panicking.expect_closed().await;
    let reason = next_reason(&mut reasons).await;
    let (_, error_thread, is_panicked) = timeout(WAIT, error_rx.recv()).await.unwrap().unwrap();

    assert_eq!(reason, CloseReason::ApplicationError);
    assert!(is_panicked, "expected PackageError::Panicked in on_error");
    assert_eq!(error_thread, healthy_worker);
    assert!(!pool.is_failed());

    // The other session on the same worker continues serving normally.
    healthy.send(b"still-working\r\n").await;
    assert_eq!(
        healthy.line().await,
        format!("still-working:{healthy_worker}")
    );

    let mut fresh = Client::connect(address).await;
    fresh.send(b"fresh\r\n").await;
    assert_eq!(fresh.line().await, format!("fresh:{healthy_worker}"));
    assert_eq!(server.info().session_count(), 2);

    drop((healthy, fresh));
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_package_handling_overlaps_on_same_worker_thread() {
    let pool = WorkerPool::new(3).unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let (connected_tx, mut connected_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .configure(|options| {
                options.package_handling = PackageHandling::Concurrent { max_in_flight: 2 };
            })
            .on_connected(move |_| {
                let connected_tx = connected_tx.clone();
                async move {
                    let _ = connected_tx.send(current_thread_name());
                }
            })
            .on_package(move |session, package| {
                let barrier = barrier.clone();
                async move {
                    let before = current_thread_name();

                    // Only completes when both packages run concurrently on the same session.
                    barrier.wait().await;
                    let after = current_thread_name();
                    session
                        .send(format!("{}:{before}:{after}\r\n", package.text))
                        .await?;
                    Ok(())
                }
            }),
    );

    let mut client = Client::connect(address).await;
    let connected_worker = timeout(WAIT, connected_rx.recv()).await.unwrap().unwrap();

    assert!(
        is_worker_thread(&connected_worker),
        "expected session on a worker thread, got {connected_worker:?}"
    );

    client.send(b"first\r\nsecond\r\n").await;
    let mut replies = [client.line().await, client.line().await];
    replies.sort();

    assert_eq!(
        replies,
        [
            format!("first:{connected_worker}:{connected_worker}"),
            format!("second:{connected_worker}:{connected_worker}"),
        ]
    );

    drop(client);
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bursts_of_concurrent_connections_echo_and_drain_to_zero() {
    let pool = WorkerPool::new(4).unwrap();
    let (closed_tx, mut closed_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        worker_echo_builder(pool.clone(), WorkerHandoff::Enter).on_closed(move |session, _| {
            let closed_tx = closed_tx.clone();
            async move {
                let _ = closed_tx.send(session.id());
            }
        }),
    );

    // A burst stays below the smallest default listen backlog (128 on macOS). A larger one can
    // overflow the accept queue before the server is scheduled, and the kernel then resets
    // connections for a reason that has nothing to do with the server.
    let bursts = 3;
    let per_burst = 100;
    let mut workers = Vec::with_capacity(bursts * per_burst);
    for burst in 0..bursts {
        let mut tasks = Vec::with_capacity(per_burst);
        for index in 0..per_burst {
            tasks.push(tokio::spawn(async move {
                let mut client = Client::connect(address).await;
                client.send(format!("echo-{burst}-{index}\r\n")).await;
                let reply = client.line().await;
                let (payload, worker) = split_tagged_reply(&reply);
                assert_eq!(payload, format!("echo-{burst}-{index}"));
                worker.to_owned()
            }));
        }

        for task in tasks {
            workers.push(timeout(WAIT, task).await.unwrap().unwrap());
        }
    }

    timeout(WAIT, async {
        for _ in 0..bursts * per_burst {
            closed_rx.recv().await.unwrap();
        }
    })
    .await
    .expect("not every session closed in time");

    assert_eq!(server.info().session_count(), 0);
    for (index, worker) in workers.iter().enumerate() {
        assert!(
            is_worker_thread(worker),
            "expected connection {index} on a worker thread, got {worker:?}"
        );
    }

    let distinct: HashSet<&str> = workers.iter().map(String::as_str).collect();
    assert_eq!(
        distinct.len(),
        4,
        "expected all 4 workers to serve connections: {distinct:?}"
    );

    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_server_without_worker_pool_runs_off_worker_threads() {
    let (connected_tx, mut connected_rx) = mpsc::unbounded_channel();
    let (closed_tx, mut closed_rx) = mpsc::unbounded_channel();
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .on_connected(move |_| {
                let connected_tx = connected_tx.clone();
                async move {
                    let _ = connected_tx.send(current_thread_name());
                }
            })
            .on_closed(move |_, _| {
                let closed_tx = closed_tx.clone();
                async move {
                    let _ = closed_tx.send(current_thread_name());
                }
            })
            .on_package(async |session, package| {
                session
                    .send(format!("{}:{}\r\n", package.text, current_thread_name()))
                    .await?;
                Ok(())
            }),
    );

    let mut clients = Vec::with_capacity(4);
    for index in 0..4 {
        let mut client = Client::connect(address).await;
        client.send(format!("plain-{index}\r\n")).await;
        let reply = client.line().await;
        let (payload, handler_thread) = split_tagged_reply(&reply);
        assert_eq!(payload, format!("plain-{index}"));
        assert!(
            !is_worker_thread(handler_thread),
            "default server without worker_pool must not run on a worker thread, got {handler_thread:?}"
        );
        clients.push(client);
    }

    drop(clients);
    for _ in 0..4 {
        let connected_thread = timeout(WAIT, connected_rx.recv()).await.unwrap().unwrap();
        assert!(
            !is_worker_thread(&connected_thread),
            "default server on_connected must not run on a worker thread, got {connected_thread:?}"
        );
        let closed_thread = timeout(WAIT, closed_rx.recv()).await.unwrap().unwrap();
        assert!(
            !is_worker_thread(&closed_thread),
            "default server on_closed must not run on a worker thread, got {closed_thread:?}"
        );
    }

    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn serve_connection_from_another_runtime_runs_on_the_runtime_that_started_the_server() {
    const OTHER: &str = "another-runtime";

    let pool = WorkerPool::new(2).unwrap();
    let (server, _address) = start(worker_echo_builder(pool.clone(), WorkerHandoff::Enter));
    let other = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name(OTHER)
        .enable_all()
        .build()
        .unwrap();
    let (peer, stream) = tokio::io::duplex(1024);
    let (r, w) = tokio::io::split(peer);
    let mut client = Client::new(r, w);

    let handed = server.clone();
    let caller = timeout(
        WAIT,
        other.spawn(async move {
            handed
                .serve_connection(stream, ConnectionInfo::default())
                .map(|()| current_thread_name())
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    client.send(b"first\r\n").await;
    let first = client.line().await;

    // The connection must not depend on the runtime that handed it over.
    other.shutdown_background();
    client.send(b"second\r\n").await;
    let second = client.line().await;

    assert_eq!(caller, OTHER);
    for (reply, expected) in [(&first, "first"), (&second, "second")] {
        let (payload, thread) = split_tagged_reply(reply);
        assert_eq!(payload, expected);
        assert!(
            !is_worker_thread(thread) && thread != OTHER,
            "a handed-over connection runs on the runtime that started the server, got {thread:?}"
        );
    }

    assert_eq!(server.info().session_count(), 1);
    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

async fn welcome_worker(client: &mut Client) -> String {
    let line = client.line().await;
    let (greeting, thread) = split_tagged_reply(&line);

    assert_eq!(greeting, "welcome");
    assert!(
        is_worker_thread(thread),
        "expected the handshake on a worker thread, got {thread:?}"
    );
    thread.to_owned()
}

async fn check_handshake_deadline_passes_while_worker_is_blocked(handoff: WorkerHandoff) {
    let pool = WorkerPool::new(2).unwrap();
    let limit = Duration::from_secs(1);
    let (blocked_tx, mut blocked_rx) = mpsc::unbounded_channel();
    let (connected_tx, mut connected_rx) = mpsc::unbounded_channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let (server, address) = start(
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .worker_handoff(handoff)
            .require_handshake()
            .configure(move |options| options.handshake_timeout = limit)
            .on_connected(move |session| {
                let connected_tx = connected_tx.clone();
                async move {
                    let _ = connected_tx.send(session.id());
                }
            })
            .on_package(move |session, package: TextPackage| {
                let blocked_tx = blocked_tx.clone();
                let release_rx = Arc::clone(&release_rx);
                async move {
                    if !session.is_handshake_complete() {
                        session.complete_handshake();
                        session
                            .send(format!("welcome:{}\r\n", current_thread_name()))
                            .await?;
                        return Ok(());
                    }

                    // Blocks this worker thread, as a misbehaving handler would.
                    let _ = blocked_tx.send(());
                    let _ = release_rx.lock().unwrap().recv_timeout(WAIT);
                    session
                        .send(format!("{}:released\r\n", package.text))
                        .await?;
                    Ok(())
                }
            }),
    );

    // Connections take the two workers in turn, so the first and the third share one.
    let mut blocker = Client::connect(address).await;
    blocker.send(b"hello\r\n").await;
    let blocked_worker = welcome_worker(&mut blocker).await;
    let mut neighbour = Client::connect(address).await;
    neighbour.send(b"hello\r\n").await;
    let free_worker = welcome_worker(&mut neighbour).await;
    assert_ne!(blocked_worker, free_worker);
    blocker.send(b"block\r\n").await;
    timeout(WAIT, blocked_rx.recv()).await.unwrap().unwrap();

    // The third connection is accepted on the runtime that started the server, where its
    // deadline starts, and waits on the blocked worker with its handshake already sent.
    let mut waiting = TcpStream::connect(address).await.unwrap();
    waiting.write_all(b"hello\r\n").await.unwrap();

    // A listener accepts in order: once the fourth connection has shaken hands on the free
    // worker, the third has been admitted. From here its deadline passes for certain.
    let mut later = Client::connect(address).await;
    later.send(b"hello\r\n").await;
    assert_eq!(welcome_worker(&mut later).await, free_worker);
    tokio::time::sleep(limit + Duration::from_millis(100)).await;
    release_tx.send(()).unwrap();
    let mut reply = Vec::new();
    let _ = timeout(WAIT, waiting.read_to_end(&mut reply))
        .await
        .expect("a connection past its handshake deadline was served instead of closed");

    assert!(
        reply.is_empty(),
        "the wait on the blocked worker must count against the handshake timeout, but the \
         handshake was answered with {:?}",
        String::from_utf8_lossy(&reply)
    );
    assert_eq!(blocker.line().await, "block:released");
    for _ in 0..3 {
        timeout(WAIT, connected_rx.recv()).await.unwrap().unwrap();
    }

    assert!(
        connected_rx.try_recv().is_err(),
        "a connection past its handshake deadline must not connect"
    );

    timeout(WAIT, server.shutdown()).await.unwrap();
    timeout(WAIT, pool.shutdown()).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handshake_deadline_passes_while_the_connection_waits_for_a_blocked_worker_enter() {
    check_handshake_deadline_passes_while_worker_is_blocked(WorkerHandoff::Enter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handshake_deadline_passes_while_the_connection_waits_for_a_blocked_worker_reregister() {
    check_handshake_deadline_passes_while_worker_is_blocked(WorkerHandoff::Reregister).await;
}
