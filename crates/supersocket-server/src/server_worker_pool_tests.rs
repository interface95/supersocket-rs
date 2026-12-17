use std::{
    collections::{HashMap, HashSet},
    future::{Future, poll_fn},
    io,
    pin::{Pin, pin},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
        mpsc as std_mpsc,
    },
    task::Poll,
    thread,
    time::{Duration, Instant},
};

use supersocket_connection::BoxStream;
use supersocket_proto::{LineFilter, TextPackage};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, duplex},
    net::TcpStream,
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};

use super::*;
use crate::{
    Detached, Detaching, SessionStatus,
    worker_pool::{TestHooks, WorkerFault, WorkerPool, WorkerPoolError},
};

const TIMEOUT: Duration = Duration::from_secs(5);

fn build_tracked_pool(
    workers: usize,
    mut hooks: TestHooks,
) -> (WorkerPool, mpsc::UnboundedReceiver<usize>) {
    let (exit_tx, exit_rx) = mpsc::unbounded_channel();
    hooks.on_worker_exit = Some(exit_tx);
    let pool = WorkerPool::builder()
        .workers(workers)
        .build_with_hooks(Arc::new(hooks))
        .expect("tracked pool should build");
    (pool, exit_rx)
}

async fn expect_all_exits(
    exit_rx: &mut mpsc::UnboundedReceiver<usize>,
    expected_workers: usize,
) -> HashSet<usize> {
    let mut exited = HashSet::with_capacity(expected_workers);

    for _ in 0..expected_workers {
        let worker = timeout(TIMEOUT, exit_rx.recv())
            .await
            .expect("timed out waiting for worker thread exit")
            .expect("worker exit channel closed before all workers exited");
        assert!(
            exited.insert(worker),
            "worker {worker} reported exit more than once"
        );
    }

    exited
}

async fn await_after_registered<F: Future>(
    fut: F,
    registered_tx: oneshot::Sender<()>,
) -> F::Output {
    let mut fut = pin!(fut);
    let mut registered_tx = Some(registered_tx);

    poll_fn(|cx| {
        if let Poll::Ready(output) = fut.as_mut().poll(cx) {
            return Poll::Ready(output);
        }

        if let Some(tx) = registered_tx.take() {
            let _ = tx.send(());
        }

        Poll::Pending
    })
    .await
}

fn current_thread_name() -> String {
    thread::current().name().unwrap_or_default().to_owned()
}

async fn send_and_read_line(stream: &mut TcpStream, line: &str) -> String {
    timeout(TIMEOUT, stream.write_all(line.as_bytes()))
        .await
        .expect("timed out writing line")
        .expect("write failed");
    timeout(TIMEOUT, stream.flush())
        .await
        .expect("timed out flushing line")
        .expect("flush failed");

    let mut reader = BufReader::new(stream);
    let mut reply = String::new();
    let n = timeout(TIMEOUT, reader.read_line(&mut reply))
        .await
        .expect("timed out reading reply line")
        .expect("read failed");
    assert!(n > 0, "unexpected EOF waiting for reply");
    reply.trim_end_matches(&['\r', '\n'][..]).to_owned()
}

struct RecordingMiddleware {
    pool: WorkerPool,
    start_called: Arc<AtomicBool>,
    events: mpsc::UnboundedSender<(&'static str, Option<usize>, String)>,
}

impl Middleware for RecordingMiddleware {
    fn start(&self, _server: &ServerInfo) -> HandlerResult {
        self.start_called.store(true, Ordering::SeqCst);
        let _ = self.events.send((
            "middleware_start",
            self.pool.current_worker(),
            current_thread_name(),
        ));
        Ok(())
    }

    fn shutdown(&self, _server: &ServerInfo) {
        let _ = self.events.send((
            "middleware_shutdown",
            self.pool.current_worker(),
            current_thread_name(),
        ));
    }

    async fn register_session(&self, _session: &Session) -> bool {
        let _ = self.events.send((
            "register",
            self.pool.current_worker(),
            current_thread_name(),
        ));
        true
    }

    async fn unregister_session(&self, _session: &Session) {
        let _ = self.events.send((
            "unregister",
            self.pool.current_worker(),
            current_thread_name(),
        ));
    }
}

struct ChannelListener(mpsc::Receiver<BoxStream>);

impl Listener for ChannelListener {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other("channel".into())
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        Ok(self
            .0
            .recv()
            .await
            .map(|stream| (stream, ConnectionInfo::default())))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_fails_on_closed_or_failed_pool_and_starts_nothing() {
    // Case 1: closed and stopped pool.
    let stopped_pool = WorkerPool::new(2).expect("pool builds");
    timeout(TIMEOUT, stopped_pool.shutdown())
        .await
        .expect("timed out shutting down pool")
        .expect("shutdown succeeds");

    let factory_called = Arc::new(AtomicBool::new(false));
    let middleware_started = Arc::new(AtomicBool::new(false));
    let on_started_called = Arc::new(AtomicBool::new(false));
    let (events_tx, _events_rx) = mpsc::unbounded_channel();

    let factory_flag = Arc::clone(&factory_called);
    let started_flag = Arc::clone(&on_started_called);
    let server = Server::builder(LineFilter::default)
        .worker_pool(stopped_pool.clone())
        .listen("127.0.0.1:0")
        .listener_factory(move || {
            factory_flag.store(true, Ordering::SeqCst);
            let (_tx, rx) = mpsc::channel(1);
            Ok(ChannelListener(rx))
        })
        .middleware(RecordingMiddleware {
            pool: stopped_pool,
            start_called: Arc::clone(&middleware_started),
            events: events_tx,
        })
        .on_started(move |_| {
            started_flag.store(true, Ordering::SeqCst);
            async {}
        })
        .build()
        .expect("server builds");

    assert!(
        matches!(
            server.start(),
            Err(Error::WorkerPool(WorkerPoolError::Closed))
        ),
        "closed pool must reject start"
    );
    assert_eq!(server.status(), ServerStatus::Idle);
    assert!(!factory_called.load(Ordering::SeqCst));
    assert!(!middleware_started.load(Ordering::SeqCst));
    assert!(!on_started_called.load(Ordering::SeqCst));

    // Case 2: pool closed while another live server still keeps its workers running.
    let leased_pool = WorkerPool::new(2).expect("pool builds");
    let live_server = Server::builder(LineFilter::default)
        .worker_pool(leased_pool.clone())
        .listen("127.0.0.1:0")
        .build()
        .expect("live server builds");
    live_server.start().expect("live server starts");
    leased_pool.close();

    let mw_started = Arc::new(AtomicBool::new(false));
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    let second_server = Server::builder(LineFilter::default)
        .worker_pool(leased_pool.clone())
        .listen("127.0.0.1:0")
        .middleware(RecordingMiddleware {
            pool: leased_pool.clone(),
            start_called: Arc::clone(&mw_started),
            events: ev_tx,
        })
        .build()
        .expect("second server builds");

    assert!(
        matches!(
            second_server.start(),
            Err(Error::WorkerPool(WorkerPoolError::Closed))
        ),
        "closed pool with active lease must reject new start"
    );
    assert_eq!(second_server.status(), ServerStatus::Idle);
    assert!(!mw_started.load(Ordering::SeqCst));

    live_server.shutdown().await;
    timeout(TIMEOUT, leased_pool.shutdown())
        .await
        .expect("timed out shutting down leased pool")
        .expect("leased pool shutdown succeeds");

    // Case 3: failed pool (worker panicked).
    let (panic_tx, panic_rx) = oneshot::channel();
    let mut faults = HashMap::new();
    faults.insert(0, WorkerFault::Panic(panic_rx));
    let (failed_pool, _exit_rx) = build_tracked_pool(
        2,
        TestHooks {
            faults: Mutex::new(faults),
            ..Default::default()
        },
    );

    panic_tx.send(()).expect("trigger worker panic");
    timeout(TIMEOUT, failed_pool.failed())
        .await
        .expect("timed out waiting for pool failure");

    let mw_started = Arc::new(AtomicBool::new(false));
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    let server_on_failed = Server::builder(LineFilter::default)
        .worker_pool(failed_pool.clone())
        .listen("127.0.0.1:0")
        .middleware(RecordingMiddleware {
            pool: failed_pool.clone(),
            start_called: Arc::clone(&mw_started),
            events: ev_tx,
        })
        .build()
        .expect("server builds");

    assert!(
        matches!(
            server_on_failed.start(),
            Err(Error::WorkerPool(WorkerPoolError::Failed))
        ),
        "failed pool must reject start"
    );
    assert_eq!(server_on_failed.status(), ServerStatus::Idle);
    assert!(!mw_started.load(Ordering::SeqCst));

    timeout(TIMEOUT, failed_pool.shutdown())
        .await
        .expect("timed out shutting down failed pool")
        .expect("failed pool shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_pool_serves_two_servers_and_outlives_a_stopped_server() {
    let (pool, mut exit_rx) = build_tracked_pool(2, TestHooks::default());

    let make_server = |pool: &WorkerPool| {
        let p = pool.clone();
        Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .listen("127.0.0.1:0")
            .on_package(move |session, pkg: TextPackage| {
                let worker = p.current_worker();
                let name = current_thread_name();
                async move {
                    session
                        .send(format!("{}:{worker:?}:{name}\r\n", pkg.text))
                        .await?;
                    Ok(())
                }
            })
            .build()
            .expect("server builds")
    };

    let server_a = make_server(&pool);
    let server_b = make_server(&pool);
    let addr_a = server_a.start().expect("server_a starts")[0]
        .tcp()
        .expect("tcp addr");
    let addr_b = server_b.start().expect("server_b starts")[0]
        .tcp()
        .expect("tcp addr");

    let mut client_a = timeout(TIMEOUT, TcpStream::connect(addr_a))
        .await
        .expect("connect timeout")
        .expect("connect a");
    let mut client_b = timeout(TIMEOUT, TcpStream::connect(addr_b))
        .await
        .expect("connect timeout")
        .expect("connect b");

    let reply_a = send_and_read_line(&mut client_a, "a1\r\n").await;
    let reply_b = send_and_read_line(&mut client_b, "b1\r\n").await;
    assert!(
        reply_a.starts_with("a1:Some(") && reply_a.contains("supersocket-worker-"),
        "unexpected reply_a: {reply_a}"
    );
    assert!(
        reply_b.starts_with("b1:Some(") && reply_b.contains("supersocket-worker-"),
        "unexpected reply_b: {reply_b}"
    );

    // Stopping server_a must release only its own lease and must never close the pool.
    server_a.shutdown().await;
    assert_eq!(server_a.status(), ServerStatus::Stopped);
    assert!(exit_rx.try_recv().is_err());

    let reply_b2 = send_and_read_line(&mut client_b, "b2\r\n").await;
    assert!(
        reply_b2.starts_with("b2:Some("),
        "server_b stopped working after server_a shut down: {reply_b2}"
    );

    // A third server can start sequentially on the same pool after server_a stopped.
    let server_c = make_server(&pool);
    let addr_c = server_c.start().expect("server_c starts")[0]
        .tcp()
        .expect("tcp addr");
    let mut client_c = timeout(TIMEOUT, TcpStream::connect(addr_c))
        .await
        .expect("connect timeout")
        .expect("connect c");
    let reply_c = send_and_read_line(&mut client_c, "c1\r\n").await;
    assert!(
        reply_c.starts_with("c1:Some("),
        "server_c failed on reused pool: {reply_c}"
    );

    // Start pool.shutdown() while server_b and server_c still hold leases.
    let (reg_tx, reg_rx) = oneshot::channel();
    let pool_shutdown = pool.clone();
    let shutdown_task = tokio::spawn(await_after_registered(
        async move { pool_shutdown.shutdown().await },
        reg_tx,
    ));
    timeout(TIMEOUT, reg_rx)
        .await
        .expect("timed out registering pool shutdown")
        .expect("pool.shutdown() returned while servers still held leases");

    // Closing server_b alone must still keep the pool alive for server_c.
    server_b.shutdown().await;
    assert!(!shutdown_task.is_finished());
    assert!(exit_rx.try_recv().is_err());
    let reply_c2 = send_and_read_line(&mut client_c, "c2\r\n").await;
    assert!(reply_c2.starts_with("c2:Some("));

    // Closing the last server releases the final lease and lets pool.shutdown() finish.
    server_c.shutdown().await;
    timeout(TIMEOUT, shutdown_task)
        .await
        .expect("timed out waiting for pool shutdown after last server stopped")
        .expect("pool shutdown task panicked")
        .expect("pool shutdown succeeded");

    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn detached_reader_writer_and_stream_keep_pool_alive() {
    #[derive(Clone, Copy)]
    enum Mode {
        ReaderOnly,
        WriterOnly,
        IntoStream,
    }

    for handoff in [WorkerHandoff::Enter, WorkerHandoff::Reregister] {
        for mode in [Mode::ReaderOnly, Mode::WriterOnly, Mode::IntoStream] {
            let (pool, mut exit_rx) = build_tracked_pool(2, TestHooks::default());
            let (detach_tx, mut detach_rx) = mpsc::unbounded_channel::<Detaching>();

            let server = Server::builder(LineFilter::default)
                .worker_pool(pool)
                .worker_handoff(handoff)
                .listen("127.0.0.1:0")
                .on_package(move |session, _pkg: TextPackage| {
                    let tx = detach_tx.clone();
                    async move {
                        let detaching = session.detach()?;
                        let _ = tx.send(detaching);
                        Ok(())
                    }
                })
                .build()
                .expect("server builds");

            let addr = server.start().expect("server starts")[0]
                .tcp()
                .expect("tcp addr");

            let mut client = timeout(TIMEOUT, TcpStream::connect(addr))
                .await
                .expect("connect timeout")
                .expect("connect");
            timeout(TIMEOUT, client.write_all(b"go\r\n"))
                .await
                .expect("write timeout")
                .expect("write");

            let detaching = timeout(TIMEOUT, detach_rx.recv())
                .await
                .expect("detach channel timeout")
                .expect("detach channel closed");
            let detached = timeout(TIMEOUT, detaching)
                .await
                .expect("detaching future timeout")
                .expect("detach returned None");

            // Shut down the server and drop the server handle. Because the pool was moved into
            // the builder, every WorkerPool handle is now gone as well.
            server.shutdown().await;
            drop(server);

            match mode {
                Mode::ReaderOnly => {
                    let Detached {
                        mut reader, writer, ..
                    } = detached;
                    drop(writer);

                    timeout(TIMEOUT, client.write_all(b"from-client"))
                        .await
                        .expect("client write timeout")
                        .expect("client write");
                    let mut buf = [0u8; 11];
                    timeout(TIMEOUT, reader.read_exact(&mut buf))
                        .await
                        .expect("detached reader timeout")
                        .expect("detached reader failed after server shutdown");
                    assert_eq!(&buf, b"from-client");
                    assert!(
                        exit_rx.try_recv().is_err(),
                        "workers exited while detached reader was alive ({handoff:?})"
                    );

                    drop(reader);
                }
                Mode::WriterOnly => {
                    let Detached {
                        reader, mut writer, ..
                    } = detached;
                    drop(reader);

                    timeout(TIMEOUT, writer.write_all(b"from-server"))
                        .await
                        .expect("detached writer timeout")
                        .expect("detached writer failed after server shutdown");
                    let mut buf = [0u8; 11];
                    timeout(TIMEOUT, client.read_exact(&mut buf))
                        .await
                        .expect("client read timeout")
                        .expect("client read");
                    assert_eq!(&buf, b"from-server");
                    assert!(
                        exit_rx.try_recv().is_err(),
                        "workers exited while detached writer was alive ({handoff:?})"
                    );

                    drop(writer);
                }
                Mode::IntoStream => {
                    let mut stream = detached.into_stream();

                    timeout(TIMEOUT, client.write_all(b"ping"))
                        .await
                        .expect("client write timeout")
                        .expect("client write");
                    let mut buf = [0u8; 4];
                    timeout(TIMEOUT, stream.read_exact(&mut buf))
                        .await
                        .expect("detached stream read timeout")
                        .expect("detached stream read failed");
                    assert_eq!(&buf, b"ping");

                    timeout(TIMEOUT, stream.write_all(b"pong"))
                        .await
                        .expect("detached stream write timeout")
                        .expect("detached stream write failed");
                    timeout(TIMEOUT, client.read_exact(&mut buf))
                        .await
                        .expect("client read timeout")
                        .expect("client read");
                    assert_eq!(&buf, b"pong");
                    assert!(
                        exit_rx.try_recv().is_err(),
                        "workers exited while detached stream was alive ({handoff:?})"
                    );

                    drop(stream);
                }
            }

            drop(client);
            let exited = expect_all_exits(&mut exit_rx, 2).await;
            assert_eq!(exited, HashSet::from([0, 1]));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_panic_shuts_down_all_servers_and_clears_container() {
    let (panic_tx, panic_rx) = oneshot::channel();
    let mut faults = HashMap::new();
    faults.insert(0, WorkerFault::Panic(panic_rx));
    let (pool, mut exit_rx) = build_tracked_pool(
        2,
        TestHooks {
            faults: Mutex::new(faults),
            ..Default::default()
        },
    );

    let (conn_a_tx, mut conn_a_rx) = mpsc::unbounded_channel::<(Session, Option<usize>)>();
    let (closed_a_tx, mut closed_a_rx) = mpsc::unbounded_channel::<(u64, CloseReason)>();
    let (shutdown_a_tx, shutdown_a_rx) = oneshot::channel::<Option<usize>>();
    let (detach_ready_tx, mut detach_ready_rx) = mpsc::unbounded_channel::<Detaching>();
    let (mw_a_tx, mut mw_a_rx) = mpsc::unbounded_channel();

    let pool_a = pool.clone();
    let pool_a_hook = pool.clone();
    let shutdown_a_slot = Arc::new(Mutex::new(Some(shutdown_a_tx)));
    let server_a = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .middleware(RecordingMiddleware {
            pool: pool.clone(),
            start_called: Arc::new(AtomicBool::new(false)),
            events: mw_a_tx,
        })
        .on_connected(move |session| {
            let worker = pool_a.current_worker();
            let _ = conn_a_tx.send((session, worker));
            async {}
        })
        .on_package(move |session, pkg: TextPackage| {
            let detach_tx = detach_ready_tx.clone();
            async move {
                if pkg.text == "detach-hold" {
                    let detaching = session.detach()?;
                    let _ = detach_tx.send(detaching);
                    // Stay parked inside the handler so handover cannot complete before panic.
                    std::future::pending::<()>().await;
                }

                Ok(())
            }
        })
        .on_closed(move |session, reason| {
            let _ = closed_a_tx.send((session.id(), reason));
            async {}
        })
        .on_shutdown(move |_| {
            let worker = pool_a_hook.current_worker();
            if let Some(tx) = shutdown_a_slot.lock().unwrap().take() {
                let _ = tx.send(worker);
            }

            async {}
        })
        .build()
        .expect("server_a builds");

    let (conn_b_tx, mut conn_b_rx) = mpsc::unbounded_channel::<(Session, Option<usize>)>();
    let (closed_b_tx, mut closed_b_rx) = mpsc::unbounded_channel::<(u64, CloseReason)>();
    let (shutdown_b_tx, shutdown_b_rx) = oneshot::channel::<Option<usize>>();
    let pool_b = pool.clone();
    let pool_b_hook = pool.clone();
    let shutdown_b_slot = Arc::new(Mutex::new(Some(shutdown_b_tx)));
    let server_b = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .on_connected(move |session| {
            let worker = pool_b.current_worker();
            let _ = conn_b_tx.send((session, worker));
            async {}
        })
        .on_closed(move |session, reason| {
            let _ = closed_b_tx.send((session.id(), reason));
            async {}
        })
        .on_shutdown(move |_| {
            let worker = pool_b_hook.current_worker();
            if let Some(tx) = shutdown_b_slot.lock().unwrap().take() {
                let _ = tx.send(worker);
            }

            async {}
        })
        .build()
        .expect("server_b builds");

    let addr_a = server_a.start().expect("server_a starts")[0]
        .tcp()
        .expect("tcp addr");
    let addr_b = server_b.start().expect("server_b starts")[0]
        .tcp()
        .expect("tcp addr");

    // Place one connection on worker 0 and one on worker 1 for each server.
    let client_a0 = timeout(TIMEOUT, TcpStream::connect(addr_a))
        .await
        .expect("connect timeout")
        .expect("connect a0");
    let (sess_a0, worker_a0) = timeout(TIMEOUT, conn_a_rx.recv())
        .await
        .expect("a0 connected timeout")
        .expect("channel closed");
    let _client_a1 = timeout(TIMEOUT, TcpStream::connect(addr_a))
        .await
        .expect("connect timeout")
        .expect("connect a1");
    let (sess_a1, worker_a1) = timeout(TIMEOUT, conn_a_rx.recv())
        .await
        .expect("a1 connected timeout")
        .expect("channel closed");
    assert_eq!(
        HashSet::from([worker_a0, worker_a1]),
        HashSet::from([Some(0), Some(1)])
    );

    let _client_b0 = timeout(TIMEOUT, TcpStream::connect(addr_b))
        .await
        .expect("connect timeout")
        .expect("connect b0");
    let (sess_b0, worker_b0) = timeout(TIMEOUT, conn_b_rx.recv())
        .await
        .expect("b0 connected timeout")
        .expect("channel closed");
    let _client_b1 = timeout(TIMEOUT, TcpStream::connect(addr_b))
        .await
        .expect("connect timeout")
        .expect("connect b1");
    let (sess_b1, worker_b1) = timeout(TIMEOUT, conn_b_rx.recv())
        .await
        .expect("b1 connected timeout")
        .expect("channel closed");
    assert_eq!(
        HashSet::from([worker_b0, worker_b1]),
        HashSet::from([Some(0), Some(1)])
    );

    assert_eq!(server_a.info().session_count(), 2);
    assert_eq!(server_b.info().session_count(), 2);

    // Park a pending `Detaching` on whichever server_a session is on worker 0.
    let (mut client_on_w0, sess_a_w0, sess_a_w1) = if worker_a0 == Some(0) {
        (client_a0, sess_a0, sess_a1)
    } else {
        (_client_a1, sess_a1, sess_a0)
    };
    let (sess_b_w0, sess_b_w1) = if worker_b0 == Some(0) {
        (sess_b0, sess_b1)
    } else {
        (sess_b1, sess_b0)
    };
    timeout(TIMEOUT, client_on_w0.write_all(b"detach-hold\r\n"))
        .await
        .expect("write timeout")
        .expect("write");
    let pending_detach = timeout(TIMEOUT, detach_ready_rx.recv())
        .await
        .expect("detach trigger timeout")
        .expect("detach channel closed");

    // Inject worker 0 panic.
    panic_tx.send(()).expect("trigger worker 0 panic");

    // Both servers must shut down automatically on their own.
    timeout(TIMEOUT, server_a.inner.stopped.cancelled())
        .await
        .expect("server_a did not stop automatically after worker panic");
    timeout(TIMEOUT, server_b.inner.stopped.cancelled())
        .await
        .expect("server_b did not stop automatically after worker panic");

    assert_eq!(server_a.status(), ServerStatus::Stopped);
    assert_eq!(server_b.status(), ServerStatus::Stopped);
    assert_eq!(server_a.info().session_count(), 0);
    assert!(server_a.info().sessions().all().is_empty());
    assert_eq!(server_b.info().session_count(), 0);
    assert!(server_b.info().sessions().all().is_empty());

    // Pending Detaching on the dead worker must resolve to None even while Session clones exist.
    let detached_outcome = timeout(TIMEOUT, pending_detach)
        .await
        .expect("Detaching hung after worker panic");
    assert!(detached_outcome.is_none());

    // Dead-worker sessions were cleaned up by Cleanup::drop.
    assert_eq!(sess_a_w0.status(), SessionStatus::Closed);
    assert_eq!(sess_b_w0.status(), SessionStatus::Closed);
    assert_eq!(sess_b_w0.close_reason(), Some(CloseReason::InternalError));

    // Surviving-worker sessions closed gracefully with ServerShutdown.
    let closed_a = timeout(TIMEOUT, closed_a_rx.recv())
        .await
        .expect("timed out waiting for server_a surviving session on_closed")
        .expect("closed_a channel closed");
    assert_eq!(closed_a, (sess_a_w1.id(), CloseReason::ServerShutdown));
    let closed_b = timeout(TIMEOUT, closed_b_rx.recv())
        .await
        .expect("timed out waiting for server_b surviving session on_closed")
        .expect("closed_b channel closed");
    assert_eq!(closed_b, (sess_b_w1.id(), CloseReason::ServerShutdown));

    // Shutdown hooks and middleware::shutdown ran on the caller's runtime.
    let hook_a_worker = timeout(TIMEOUT, shutdown_a_rx)
        .await
        .expect("shutdown_a hook timeout")
        .expect("shutdown_a sender dropped");
    let hook_b_worker = timeout(TIMEOUT, shutdown_b_rx)
        .await
        .expect("shutdown_b hook timeout")
        .expect("shutdown_b sender dropped");
    assert_eq!(hook_a_worker, None);
    assert_eq!(hook_b_worker, None);

    let mut mw_shutdown_seen = false;
    while let Ok((event, worker, _)) = mw_a_rx.try_recv() {
        if event == "middleware_shutdown" {
            assert_eq!(worker, None);
            mw_shutdown_seen = true;
        }
    }
    assert!(mw_shutdown_seen, "middleware::shutdown did not run");

    // Worker 0 exited; surviving worker 1 stays alive until the caller shuts down the pool.
    let exited_first = timeout(TIMEOUT, exit_rx.recv())
        .await
        .expect("timed out waiting for worker 0 exit")
        .expect("exit channel closed");
    assert_eq!(exited_first, 0);
    assert!(
        exit_rx.try_recv().is_err(),
        "servers must not close the pool after worker panic"
    );

    // Both servers released their leases, so pool.shutdown() finishes immediately.
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool after worker panic")
        .expect("pool shutdown succeeds");
    let exited_second = timeout(TIMEOUT, exit_rx.recv())
        .await
        .expect("timed out waiting for surviving worker 1 exit")
        .expect("exit channel closed");
    assert_eq!(exited_second, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_pool_drops_accepted_connection_and_releases_slot() {
    for handoff in [WorkerHandoff::Enter, WorkerHandoff::Reregister] {
        let pool = WorkerPool::new(2).expect("pool builds");
        let connected = Arc::new(AtomicBool::new(false));
        let connected_flag = Arc::clone(&connected);

        let server = Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .worker_handoff(handoff)
            .listen("127.0.0.1:0")
            .configure(|options| options.max_connections = Some(1))
            .on_connected(move |session| {
                // Only flag TCP connections; serve_connection uses default 0.0.0.0:0.
                if session.remote_addr().port() != 0 {
                    connected_flag.store(true, Ordering::SeqCst);
                }

                async {}
            })
            .build()
            .expect("server builds");

        let addr = server.start().expect("server starts")[0]
            .tcp()
            .expect("tcp addr");

        // Close the pool while the server's lease keeps workers running.
        pool.close();

        // Connect three times in sequence with max_connections = 1: if any rejected connection
        // leaked its slot, subsequent connections would block waiting for a permit instead of
        // being accepted and closed.
        for attempt in 0..3 {
            let mut client = timeout(TIMEOUT, TcpStream::connect(addr))
                .await
                .unwrap_or_else(|_| panic!("connect {attempt} timed out ({handoff:?})"))
                .expect("connect failed");
            let mut buf = [0u8; 16];
            let read = timeout(TIMEOUT, client.read(&mut buf))
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "accepted connection {attempt} was not dropped after pool.close() ({handoff:?})"
                    )
                });
            match read {
                Ok(0) | Err(_) => {}
                Ok(n) => panic!("expected dropped connection, received {n} bytes ({handoff:?})"),
            }
        }

        assert!(
            !connected.load(Ordering::SeqCst),
            "TCP connection ran on_connected despite closed pool ({handoff:?})"
        );

        // The single connection slot must also be free for a direct serve_connection call.
        let (peer, stream) = duplex(32);
        server
            .serve_connection(stream, ConnectionInfo::default())
            .expect("connection slot was leaked by dropped worker dispatch");
        drop(peer);

        server.shutdown().await;
        timeout(TIMEOUT, pool.shutdown())
            .await
            .expect("timed out shutting down pool")
            .expect("pool shutdown succeeds");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_from_worker_completes_without_deadlock_and_finalizes_on_caller() {
    // Case 1: with on_shutdown hook and middleware, triggered from a handler's tokio::spawn
    // (which runs on the connection's worker runtime).
    {
        let pool = WorkerPool::new(2).expect("pool builds");
        let server_cell: Arc<OnceLock<Server<TextPackage>>> = Arc::new(OnceLock::new());
        let (done_tx, done_rx) = oneshot::channel::<ServerStatus>();
        let done_slot = Arc::new(Mutex::new(Some(done_tx)));
        let (hook_tx, hook_rx) = oneshot::channel::<Option<usize>>();
        let hook_slot = Arc::new(Mutex::new(Some(hook_tx)));
        let (mw_tx, mut mw_rx) = mpsc::unbounded_channel();

        let server_cell_handler = Arc::clone(&server_cell);
        let pool_handler = pool.clone();
        let pool_hook = pool.clone();
        let server = Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .listen("127.0.0.1:0")
            .middleware(RecordingMiddleware {
                pool: pool.clone(),
                start_called: Arc::new(AtomicBool::new(false)),
                events: mw_tx,
            })
            .on_package(move |_session, _pkg: TextPackage| {
                let server = server_cell_handler
                    .get()
                    .expect("server registered")
                    .clone();
                let done_slot = Arc::clone(&done_slot);
                let worker_at_spawn = pool_handler.current_worker();
                async move {
                    assert!(
                        worker_at_spawn.is_some(),
                        "package handler should run on a worker"
                    );
                    tokio::spawn(async move {
                        server.shutdown().await;
                        if let Some(tx) = done_slot.lock().unwrap().take() {
                            let _ = tx.send(server.status());
                        }
                    });
                    Ok(())
                }
            })
            .on_shutdown(move |_| {
                let worker = pool_hook.current_worker();
                if let Some(tx) = hook_slot.lock().unwrap().take() {
                    let _ = tx.send(worker);
                }

                async {}
            })
            .build()
            .expect("server builds");
        server_cell.set(server.clone()).expect("set server cell");

        let addr = server.start().expect("server starts")[0]
            .tcp()
            .expect("tcp addr");
        let mut client = timeout(TIMEOUT, TcpStream::connect(addr))
            .await
            .expect("connect timeout")
            .expect("connect");
        timeout(TIMEOUT, client.write_all(b"stop\r\n"))
            .await
            .expect("write timeout")
            .expect("write");

        let status = timeout(TIMEOUT, done_rx)
            .await
            .expect("shutdown from worker deadlocked")
            .expect("done sender dropped");
        assert_eq!(status, ServerStatus::Stopped);
        assert_eq!(server.info().session_count(), 0);

        let hook_worker = timeout(TIMEOUT, hook_rx)
            .await
            .expect("on_shutdown hook timeout")
            .expect("hook sender dropped");
        assert_eq!(
            hook_worker, None,
            "on_shutdown must run on caller runtime, not worker"
        );

        let mut mw_shutdown_worker = None;
        while let Ok((event, worker, _)) = mw_rx.try_recv() {
            if event == "middleware_shutdown" {
                mw_shutdown_worker = Some(worker);
            }
        }
        assert_eq!(
            mw_shutdown_worker,
            Some(None),
            "middleware::shutdown must run on caller runtime, not worker"
        );

        timeout(TIMEOUT, pool.shutdown())
            .await
            .expect("pool shutdown timeout")
            .expect("pool shutdown succeeds");
    }

    // Case 2: without on_shutdown hooks, awaited directly from pool.spawn_on(0, ...).
    {
        let pool = WorkerPool::new(2).expect("pool builds");
        let (mw_tx, mut mw_rx) = mpsc::unbounded_channel();
        let server = Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .listen("127.0.0.1:0")
            .middleware(RecordingMiddleware {
                pool: pool.clone(),
                start_called: Arc::new(AtomicBool::new(false)),
                events: mw_tx,
            })
            .build()
            .expect("server builds");
        server.start().expect("server starts");

        let (done_tx, done_rx) = oneshot::channel();
        let server_clone = server.clone();
        let pool_check = pool.clone();
        pool.spawn_on(0, async move {
            assert_eq!(pool_check.current_worker(), Some(0));
            server_clone.shutdown().await;
            let _ = done_tx.send(server_clone.status());
        })
        .expect("spawn_on succeeds");

        let status = timeout(TIMEOUT, done_rx)
            .await
            .expect("shutdown from worker without hooks deadlocked")
            .expect("done sender dropped");
        assert_eq!(status, ServerStatus::Stopped);

        let mut mw_shutdown_worker = None;
        while let Ok((event, worker, _)) = mw_rx.try_recv() {
            if event == "middleware_shutdown" {
                mw_shutdown_worker = Some(worker);
            }
        }
        assert_eq!(
            mw_shutdown_worker,
            Some(None),
            "middleware::shutdown must run on caller runtime even without on_shutdown hooks"
        );

        timeout(TIMEOUT, pool.shutdown())
            .await
            .expect("pool shutdown timeout")
            .expect("pool shutdown succeeds");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn supervisor_and_stopped_server_do_not_keep_pool_alive() {
    let (pool, mut exit_rx) = build_tracked_pool(2, TestHooks::default());

    let server = Server::builder(LineFilter::default)
        .worker_pool(pool)
        .listen("127.0.0.1:0")
        .build()
        .expect("server builds");
    server.start().expect("server starts");
    assert!(exit_rx.try_recv().is_err());

    server.shutdown().await;
    assert_eq!(server.status(), ServerStatus::Stopped);

    // Even while `server` is still held in scope, its lease, pool handle and supervisor must all
    // have been released so the pool threads exit without calling `pool.close()`.
    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));
    drop(server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn smoke_round_robin_handoff_modes_and_runtime_boundaries() {
    for handoff in [WorkerHandoff::Enter, WorkerHandoff::Reregister] {
        let pool = WorkerPool::new(2).expect("pool builds");
        let (custom_tx, custom_rx) = mpsc::channel::<BoxStream>(4);
        let (started_tx, started_rx) = oneshot::channel::<Option<usize>>();
        let started_slot = Arc::new(Mutex::new(Some(started_tx)));
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<Option<usize>>();
        let shutdown_slot = Arc::new(Mutex::new(Some(shutdown_tx)));
        let (mw_tx, mut mw_rx) = mpsc::unbounded_channel();
        let (closed_tx, mut closed_rx) = mpsc::unbounded_channel::<(u64, Option<usize>, String)>();

        let pool_started = pool.clone();
        let pool_shutdown = pool.clone();
        let pool_pkg = pool.clone();
        let pool_closed = pool.clone();

        let server = Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .worker_handoff(handoff)
            .listen("127.0.0.1:0")
            .listener(ChannelListener(custom_rx))
            .middleware(RecordingMiddleware {
                pool: pool.clone(),
                start_called: Arc::new(AtomicBool::new(false)),
                events: mw_tx,
            })
            .on_started(move |_| {
                let worker = pool_started.current_worker();
                if let Some(tx) = started_slot.lock().unwrap().take() {
                    let _ = tx.send(worker);
                }

                async {}
            })
            .on_shutdown(move |_| {
                let worker = pool_shutdown.current_worker();
                if let Some(tx) = shutdown_slot.lock().unwrap().take() {
                    let _ = tx.send(worker);
                }

                async {}
            })
            .on_package(move |session, _pkg: TextPackage| {
                let worker = pool_pkg.current_worker();
                let name = current_thread_name();
                async move {
                    session
                        .send(format!("{}:{worker:?}:{name}\r\n", session.id()))
                        .await?;
                    Ok(())
                }
            })
            .on_closed(move |session, _reason| {
                let _ = closed_tx.send((
                    session.id(),
                    pool_closed.current_worker(),
                    current_thread_name(),
                ));
                async {}
            })
            .build()
            .expect("server builds");

        let addrs = server.start_async().await.expect("server starts");
        let addr = addrs[0].tcp().expect("tcp addr");

        assert_eq!(
            timeout(TIMEOUT, started_rx)
                .await
                .expect("on_started timeout")
                .expect("started dropped"),
            None
        );

        // Connect 4 TCP clients sequentially: expect round-robin across workers 0 and 1, and
        // confirm each stays pinned to the same worker across two packages and on_closed.
        let mut counts = [0usize; 2];
        for _ in 0..4 {
            let mut client = timeout(TIMEOUT, TcpStream::connect(addr))
                .await
                .expect("connect timeout")
                .expect("connect");
            let r1 = send_and_read_line(&mut client, "one\r\n").await;
            let r2 = send_and_read_line(&mut client, "two\r\n").await;
            assert_eq!(r1, r2, "session moved across workers ({handoff:?})");

            let parts: Vec<&str> = r1.split(':').collect();
            let sid: u64 = parts[0].parse().expect("session id");
            let worker = match parts[1] {
                "Some(0)" => 0,
                "Some(1)" => 1,
                other => panic!("TCP connection did not run on a worker: {other} ({handoff:?})"),
            };
            assert_eq!(parts[2], format!("supersocket-worker-{worker}"));
            counts[worker] += 1;

            drop(client);
            let (closed_id, closed_worker, closed_name) = timeout(TIMEOUT, closed_rx.recv())
                .await
                .expect("on_closed timeout")
                .expect("closed channel closed");
            assert_eq!(closed_id, sid);
            assert_eq!(closed_worker, Some(worker));
            assert_eq!(closed_name, format!("supersocket-worker-{worker}"));
        }
        assert_eq!(counts, [2, 2], "unbalanced round-robin ({handoff:?})");

        // Custom listener connection must run on caller's runtime.
        let (mut custom_peer, custom_stream) = duplex(128);
        custom_tx
            .send(Box::new(custom_stream))
            .await
            .expect("send custom stream");
        timeout(TIMEOUT, custom_peer.write_all(b"hi\r\n"))
            .await
            .expect("custom write timeout")
            .expect("custom write");
        let mut line = String::new();
        let mut reader = BufReader::new(&mut custom_peer);
        timeout(TIMEOUT, reader.read_line(&mut line))
            .await
            .expect("custom read timeout")
            .expect("custom read");
        assert!(
            line.contains(":None:"),
            "custom listener ran on worker: {line}"
        );
        drop(custom_peer);
        let (_, custom_closed_worker, _) = timeout(TIMEOUT, closed_rx.recv())
            .await
            .expect("custom on_closed timeout")
            .expect("closed channel closed");
        assert_eq!(custom_closed_worker, None);

        // serve_connection called from a worker thread must still run on caller's runtime.
        let (mut direct_peer, direct_stream) = duplex(128);
        let server_for_worker = server.clone();
        let (served_tx, served_rx) = oneshot::channel();
        pool.spawn_on(0, async move {
            let res = server_for_worker.serve_connection(direct_stream, ConnectionInfo::default());
            let _ = served_tx.send(res);
        })
        .expect("spawn_on succeeds");
        timeout(TIMEOUT, served_rx)
            .await
            .expect("serve_connection timeout")
            .expect("served dropped")
            .expect("serve_connection failed");
        timeout(TIMEOUT, direct_peer.write_all(b"direct\r\n"))
            .await
            .expect("direct write timeout")
            .expect("direct write");
        let mut direct_line = String::new();
        let mut direct_reader = BufReader::new(&mut direct_peer);
        timeout(TIMEOUT, direct_reader.read_line(&mut direct_line))
            .await
            .expect("direct read timeout")
            .expect("direct read");
        assert!(
            direct_line.contains(":None:"),
            "serve_connection ran on worker: {direct_line}"
        );
        drop(direct_peer);
        let (_, direct_closed_worker, _) = timeout(TIMEOUT, closed_rx.recv())
            .await
            .expect("direct on_closed timeout")
            .expect("closed channel closed");
        assert_eq!(direct_closed_worker, None);

        server.shutdown().await;
        assert_eq!(
            timeout(TIMEOUT, shutdown_rx)
                .await
                .expect("on_shutdown timeout")
                .expect("shutdown dropped"),
            None
        );

        let mut mw_start = None;
        let mut mw_shutdown = None;
        let mut tcp_regs = 0usize;
        let mut tcp_unregs = 0usize;
        while let Ok((event, worker, _)) = mw_rx.try_recv() {
            match event {
                "middleware_start" => mw_start = Some(worker),
                "middleware_shutdown" => mw_shutdown = Some(worker),
                "register" if worker.is_some() => tcp_regs += 1,
                "unregister" if worker.is_some() => tcp_unregs += 1,
                _ => {}
            }
        }
        assert_eq!(mw_start, Some(None));
        assert_eq!(mw_shutdown, Some(None));
        assert_eq!(tcp_regs, 4);
        assert_eq!(tcp_unregs, 4);

        timeout(TIMEOUT, pool.shutdown())
            .await
            .expect("pool shutdown timeout")
            .expect("pool shutdown succeeds");
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn smoke_unix_listener_dispatches_to_workers_for_both_handoff_modes() {
    use std::sync::atomic::AtomicU64;

    static NEXT_SOCK: AtomicU64 = AtomicU64::new(0);

    for handoff in [WorkerHandoff::Enter, WorkerHandoff::Reregister] {
        let id = NEXT_SOCK.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("ss-wp-u-{}-{id}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);

        let pool = WorkerPool::new(2).expect("pool builds");
        let pool_pkg = pool.clone();
        let server = Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .worker_handoff(handoff)
            .listen_unix(&path)
            .on_package(move |session, _pkg: TextPackage| {
                let worker = pool_pkg.current_worker();
                let name = current_thread_name();
                async move {
                    session.send(format!("{worker:?}:{name}\r\n")).await?;
                    Ok(())
                }
            })
            .build()
            .expect("unix server builds");
        server.start().expect("unix server starts");

        let mut seen = HashSet::new();
        for _ in 0..2 {
            let mut client = timeout(TIMEOUT, tokio::net::UnixStream::connect(&path))
                .await
                .expect("unix connect timeout")
                .expect("unix connect");
            timeout(TIMEOUT, client.write_all(b"hi\r\n"))
                .await
                .expect("unix write timeout")
                .expect("unix write");
            let mut reader = BufReader::new(&mut client);
            let mut reply = String::new();
            timeout(TIMEOUT, reader.read_line(&mut reply))
                .await
                .expect("unix read timeout")
                .expect("unix read");
            let trimmed = reply.trim_end_matches(&['\r', '\n'][..]).to_owned();
            assert!(
                trimmed == "Some(0):supersocket-worker-0"
                    || trimmed == "Some(1):supersocket-worker-1",
                "unexpected unix worker reply: {trimmed} ({handoff:?})"
            );
            seen.insert(trimmed);
        }

        assert_eq!(
            seen.len(),
            2,
            "unix round-robin missed a worker ({handoff:?})"
        );
        server.shutdown().await;
        let _ = std::fs::remove_file(&path);
        timeout(TIMEOUT, pool.shutdown())
            .await
            .expect("pool shutdown timeout")
            .expect("pool shutdown succeeds");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn enter_round_robin_across_two_listeners_without_skew() {
    let pool = WorkerPool::new(2).expect("pool builds");
    let pool_pkg = pool.clone();

    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .worker_handoff(WorkerHandoff::Enter)
        .listen("127.0.0.1:0")
        .listen("127.0.0.1:0")
        .on_package(move |session, _pkg: TextPackage| {
            let worker = pool_pkg.current_worker();
            async move {
                session.send(format!("{worker:?}\r\n")).await?;
                Ok(())
            }
        })
        .build()
        .expect("server builds");

    let addrs = server.start().expect("server starts");
    let addr0 = addrs[0].tcp().expect("tcp addr 0");
    let addr1 = addrs[1].tcp().expect("tcp addr 1");

    let mut c0 = timeout(TIMEOUT, TcpStream::connect(addr0))
        .await
        .expect("connect 0 timeout")
        .expect("connect 0");
    let r0 = send_and_read_line(&mut c0, "a\r\n").await;

    let mut c1 = timeout(TIMEOUT, TcpStream::connect(addr1))
        .await
        .expect("connect 1 timeout")
        .expect("connect 1");
    let r1 = send_and_read_line(&mut c1, "b\r\n").await;

    assert_eq!(
        HashSet::from([r0.as_str(), r1.as_str()]),
        HashSet::from(["Some(0)", "Some(1)"]),
        "two listeners on Enter mode must not both land on worker 0"
    );

    drop(c0);
    drop(c1);
    server.shutdown().await;
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("pool shutdown timeout")
        .expect("pool shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn smoke_tcp_layer_and_connection_factory_run_on_worker() {
    use crate::{ConnectionFactory, ConnectionParts, StreamLayer};

    struct PassThroughLayer(WorkerPool);

    impl StreamLayer for PassThroughLayer {
        async fn wrap(
            &self,
            stream: BoxStream,
            _connection: &ConnectionInfo,
        ) -> io::Result<BoxStream> {
            assert!(
                self.0.current_worker().is_some(),
                "StreamLayer::wrap should run on worker"
            );
            Ok(stream)
        }
    }

    struct SplitFactory(WorkerPool);

    impl ConnectionFactory for SplitFactory {
        async fn create(
            &self,
            stream: BoxStream,
            _connection: &ConnectionInfo,
        ) -> io::Result<ConnectionParts> {
            assert!(
                self.0.current_worker().is_some(),
                "ConnectionFactory::create should run on worker"
            );
            let (reader, writer) = tokio::io::split(stream);
            Ok(ConnectionParts::new(reader, writer))
        }
    }

    for handoff in [WorkerHandoff::Enter, WorkerHandoff::Reregister] {
        let pool = WorkerPool::new(2).expect("pool builds");
        let pool_accept = pool.clone();
        let pool_cfg = pool.clone();
        let pool_pkg = pool.clone();

        let server = Server::builder(LineFilter::default)
            .worker_pool(pool.clone())
            .worker_handoff(handoff)
            .listen("127.0.0.1:0")
            .configure_socket(move |_| {
                assert!(
                    pool_cfg.current_worker().is_some(),
                    "configure_socket should run on worker"
                );
            })
            .on_accept(move |_| {
                assert!(
                    pool_accept.current_worker().is_some(),
                    "on_accept should run on worker"
                );
                true
            })
            .stream_layer(PassThroughLayer(pool.clone()))
            .connection_factory(SplitFactory(pool.clone()))
            .on_package(move |session, pkg: TextPackage| {
                let worker = pool_pkg.current_worker();
                async move {
                    session.send(format!("{}:{worker:?}\r\n", pkg.text)).await?;
                    Ok(())
                }
            })
            .build()
            .expect("server builds");

        let addr = server.start().expect("server starts")[0]
            .tcp()
            .expect("tcp addr");
        let mut client = timeout(TIMEOUT, TcpStream::connect(addr))
            .await
            .expect("connect timeout")
            .expect("connect");
        let reply = send_and_read_line(&mut client, "layered\r\n").await;
        assert!(
            reply == "layered:Some(0)" || reply == "layered:Some(1)",
            "unexpected layered reply: {reply} ({handoff:?})"
        );

        drop(client);
        server.shutdown().await;
        timeout(TIMEOUT, pool.shutdown())
            .await
            .expect("pool shutdown timeout")
            .expect("pool shutdown succeeds");
    }
}

#[cfg(feature = "config")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hot_reload_generations_share_worker_pool() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("servers.json");
    std::fs::write(
        &path,
        r#"{"servers":[{"name":"first","server_type":"echo","listeners":[{"address":"127.0.0.1:0"}]}]}"#,
    )
    .expect("write config");

    let (pool, mut exit_rx) = build_tracked_pool(2, TestHooks::default());
    let factory_pool = pool.clone();
    let host = crate::Bootstrap::load_with_env(&path, "APP", [])
        .expect("load config")
        .reload_interval(Duration::ZERO)
        .register("echo", move || {
            let p = factory_pool.clone();
            Server::builder(LineFilter::default)
                .worker_pool(factory_pool.clone())
                .on_package(move |session, pkg: TextPackage| {
                    let worker = p.current_worker();
                    async move {
                        session.send(format!("{}:{worker:?}\r\n", pkg.text)).await?;
                        Ok(())
                    }
                })
        })
        .start()
        .await
        .expect("bootstrap start");

    let addr = host.get("first").expect("first").addresses()[0]
        .tcp()
        .expect("tcp addr");

    let mut client1 = timeout(TIMEOUT, TcpStream::connect(addr))
        .await
        .expect("connect1 timeout")
        .expect("connect1");
    let r1 = send_and_read_line(&mut client1, "gen1\r\n").await;
    assert!(r1.starts_with("gen1:Some("), "unexpected gen1 reply: {r1}");

    // Trigger hot reload replacement on the same listening port: the new generation reuses the
    // bound listener and shares the same WorkerPool while the old generation drains.
    host.update("first", |cfg| {
        cfg.options.listeners[0].address = addr.to_string();
        cfg.options.max_package_length = 128;
    })
    .await
    .expect("host update");

    let mut client2 = timeout(TIMEOUT, TcpStream::connect(addr))
        .await
        .expect("connect2 timeout")
        .expect("connect2");
    let r2 = send_and_read_line(&mut client2, "gen2\r\n").await;
    assert!(r2.starts_with("gen2:Some("), "unexpected gen2 reply: {r2}");

    // Existing connection on the draining generation still runs on the shared pool.
    let r1_again = send_and_read_line(&mut client1, "still1\r\n").await;
    assert!(
        r1_again.starts_with("still1:Some("),
        "draining generation failed: {r1_again}"
    );

    drop(client1);
    drop(client2);
    host.shutdown().await;
    drop(host);
    drop(pool);

    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_task_awaiting_shutdown_resumes_after_the_last_pool_handle_is_dropped() {
    let pool = WorkerPool::new(2).expect("pool builds");
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .build()
        .expect("server builds");
    server.start().expect("server starts");

    let (go_tx, go_rx) = oneshot::channel::<()>();
    let (done_tx, done_rx) = oneshot::channel();
    let waiter = server.clone();
    pool.spawn_on(0, async move {
        let _ = go_rx.await;
        waiter.shutdown().await;
        let _ = done_tx.send(waiter.status());
    })
    .expect("spawn_on succeeds");

    // From here on the server holds the only pool handle and the only lease, so finishing the
    // shutdown is what lets the workers stop.
    drop(pool);
    drop(server);
    go_tx.send(()).expect("the waiter is alive");

    let status = timeout(TIMEOUT, done_rx)
        .await
        .expect("the waiter never resumed")
        .expect("the worker dropped the task that awaited shutdown");
    assert_eq!(status, ServerStatus::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_failure_finishes_a_shutdown_whose_only_waiter_was_cancelled() {
    let (fault_tx, fault_rx) = oneshot::channel();
    let mut faults = HashMap::new();
    faults.insert(1, WorkerFault::EarlyReturn(fault_rx));
    let (pool, _exit_rx) = build_tracked_pool(
        2,
        TestHooks {
            faults: Mutex::new(faults),
            ..Default::default()
        },
    );
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .build()
        .expect("server builds");
    server.start().expect("server starts");

    // The only caller of shutdown gives up while the server drains. The token keeps the drain
    // open for the first poll, whatever the accept loop does meanwhile.
    let draining = server.inner.tracker.token();
    {
        let mut shutdown = pin!(server.shutdown());
        let first = poll_fn(|cx| Poll::Ready(shutdown.as_mut().poll(cx))).await;
        assert!(first.is_pending(), "shutdown finished on its first poll");
    }

    drop(draining);
    timeout(TIMEOUT, server.inner.tracker.wait())
        .await
        .expect("the server did not drain");
    assert_eq!(server.status(), ServerStatus::Stopping);

    fault_tx.send(()).expect("worker 1 waits for its fault");
    timeout(TIMEOUT, pool.failed())
        .await
        .expect("the pool did not report the failure");

    timeout(TIMEOUT, server.inner.stopped.cancelled())
        .await
        .expect("nobody finished the shutdown after the worker failed");
    assert_eq!(server.status(), ServerStatus::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_start_runtime_closes_sessions_on_workers() {
    let pool = WorkerPool::new(2).expect("pool builds");
    let starter = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("runtime builds");
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .on_package(|session, package: TextPackage| async move {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .build()
        .expect("server builds");
    let addr = {
        let _starter = starter.enter();
        server.start().expect("server starts")[0]
            .tcp()
            .expect("tcp addr")
    };
    let mut client = timeout(TIMEOUT, TcpStream::connect(addr))
        .await
        .expect("connect timeout")
        .expect("connect");
    assert_eq!(send_and_read_line(&mut client, "hello\r\n").await, "hello");

    // The application loses the runtime that started the server, and its handle to the server.
    drop(server);
    starter.shutdown_background();

    let mut rest = Vec::new();
    let _ = timeout(TIMEOUT, client.read_to_end(&mut rest))
        .await
        .expect("the session on the worker was left open");
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("an idle session kept the pool alive")
        .expect("pool shutdown succeeds");
}

struct ClosePoolOnStart {
    pool: WorkerPool,
    shut_down: Arc<AtomicBool>,
}

impl Middleware for ClosePoolOnStart {
    fn start(&self, _server: &ServerInfo) -> HandlerResult {
        self.pool.close();
        Ok(())
    }

    fn shutdown(&self, _server: &ServerInfo) {
        self.shut_down.store(true, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_the_pool_during_startup_fails_start_and_rolls_back() {
    let pool = WorkerPool::new(2).expect("pool builds");
    let shut_down = Arc::new(AtomicBool::new(false));
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .middleware(ClosePoolOnStart {
            pool: pool.clone(),
            shut_down: Arc::clone(&shut_down),
        })
        .build()
        .expect("server builds");

    let started = server.start();

    assert!(
        matches!(started, Err(Error::WorkerPool(WorkerPoolError::Closed))),
        "a pool closed during startup must fail start, got {started:?}"
    );
    assert_eq!(server.status(), ServerStatus::Idle);
    assert!(
        shut_down.load(Ordering::SeqCst),
        "the middleware that had started was not rolled back"
    );
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("the failed start kept a lease")
        .expect("pool shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_still_finishes_after_the_start_runtime_is_gone() {
    let pool = WorkerPool::new(2).expect("pool builds");
    let starter = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("runtime builds");
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .build()
        .expect("server builds");
    let addr = {
        let _starter = starter.enter();
        server.start().expect("server starts")[0]
            .tcp()
            .expect("tcp addr")
    };
    let mut client = timeout(TIMEOUT, TcpStream::connect(addr))
        .await
        .expect("connect timeout")
        .expect("connect");

    starter.shutdown_background();
    let mut rest = Vec::new();
    let _ = timeout(TIMEOUT, client.read_to_end(&mut rest))
        .await
        .expect("the session on the worker was left open");
    timeout(TIMEOUT, server.shutdown())
        .await
        .expect("shutdown waited for the runtime that is gone");

    assert_eq!(server.status(), ServerStatus::Stopped);
    assert_eq!(server.info().session_count(), 0);
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("the stopped server kept the pool alive")
        .expect("pool shutdown succeeds");
}

#[test]
fn a_supervisor_dropped_before_its_first_poll_still_cancels_the_server() {
    let pool = WorkerPool::new(1).expect("pool builds");
    // Nothing drives this runtime, so no task spawned on it is ever polled.
    let starter = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime builds");
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .build()
        .expect("server builds");
    {
        let _starter = starter.enter();
        server.start().expect("server starts");
    }
    assert!(!server.inner.shutdown.is_cancelled());

    drop(starter);

    assert!(
        server.inner.shutdown.is_cancelled(),
        "a supervisor that was never polled left the server running without its runtime"
    );
    let finisher = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime builds");
    finisher.block_on(async {
        timeout(TIMEOUT, server.shutdown())
            .await
            .expect("shutdown waited for the runtime that is gone");
        assert_eq!(server.status(), ServerStatus::Stopped);
        timeout(TIMEOUT, pool.shutdown())
            .await
            .expect("the stopped server kept the pool alive")
            .expect("pool shutdown succeeds");
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_future_that_is_no_longer_polled_does_not_keep_the_pool_alive() {
    let pool = WorkerPool::new(2).expect("pool builds");
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .build()
        .expect("server builds");
    server.start().expect("server starts");

    // A caller outside the pool polls its shutdown once and then only keeps the future. The
    // token keeps the drain open for that poll, whatever the accept loop does meanwhile.
    let draining = server.inner.tracker.token();
    let mut parked = Box::pin(server.shutdown());
    let first = poll_fn(|cx| Poll::Ready(parked.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "shutdown finished on its first poll");
    drop(draining);

    timeout(TIMEOUT, server.shutdown())
        .await
        .expect("another caller could not finish the shutdown");

    assert_eq!(server.status(), ServerStatus::Stopped);
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("a shutdown future that is no longer polled kept the pool alive")
        .expect("pool shutdown succeeds");
    drop(parked);
}

type MovedShutdown = Pin<Box<dyn Future<Output = ()> + Send>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_future_moved_onto_a_worker_is_resumed_before_the_workers_stop() {
    let pool = WorkerPool::new(2).expect("pool builds");
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .build()
        .expect("server builds");
    server.start().expect("server starts");

    // First polled outside the pool. The token keeps the drain open for that poll.
    let draining = server.inner.tracker.token();
    let waiter = server.clone();
    let mut moved: MovedShutdown = Box::pin(async move { waiter.shutdown().await });
    let first = poll_fn(|cx| Poll::Ready(moved.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "shutdown finished on its first poll");

    let (polled_tx, polled_rx) = oneshot::channel();
    let (done_tx, done_rx) = oneshot::channel();
    pool.spawn_on(0, async move {
        let again = poll_fn(|cx| Poll::Ready(moved.as_mut().poll(cx))).await;
        assert!(again.is_pending(), "shutdown finished while it drained");
        let _ = polled_tx.send(());
        moved.await;
        let _ = done_tx.send(());
    })
    .expect("spawn_on succeeds");
    timeout(TIMEOUT, polled_rx)
        .await
        .expect("the worker never polled the future")
        .expect("the worker dropped the future");

    assert_eq!(
        pool.lease_count(),
        2,
        "the future polled on a worker holds no lease besides the server's"
    );

    // From here on the server holds the only pool handle and the only lease of its own.
    drop(pool);
    drop(draining);
    timeout(TIMEOUT, server.shutdown())
        .await
        .expect("another caller could not finish the shutdown");

    timeout(TIMEOUT, done_rx)
        .await
        .expect("the future on the worker never resumed")
        .expect("the workers stopped before the shutdown future that was moved onto one resumed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_future_moved_off_a_worker_does_not_keep_the_pool_alive() {
    let pool = WorkerPool::new(2).expect("pool builds");
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .listen("127.0.0.1:0")
        .build()
        .expect("server builds");
    server.start().expect("server starts");

    // First polled on a worker. The token keeps the drain open for that poll.
    let draining = server.inner.tracker.token();
    let waiter = server.clone();
    let (handed_tx, handed_rx) = oneshot::channel::<MovedShutdown>();
    pool.spawn_on(0, async move {
        let mut moved: MovedShutdown = Box::pin(async move { waiter.shutdown().await });
        let first = poll_fn(|cx| Poll::Ready(moved.as_mut().poll(cx))).await;
        assert!(first.is_pending(), "shutdown finished on its first poll");
        let _ = handed_tx.send(moved);
    })
    .expect("spawn_on succeeds");
    let mut moved = timeout(TIMEOUT, handed_rx)
        .await
        .expect("the worker never handed the future over")
        .expect("the worker dropped the future");
    assert_eq!(
        pool.lease_count(),
        2,
        "the future polled on a worker holds no lease besides the server's"
    );

    // Polled once where it lives now, outside the pool, and then only kept.
    let again = poll_fn(|cx| Poll::Ready(moved.as_mut().poll(cx))).await;
    assert!(again.is_pending(), "shutdown finished while it drained");
    assert_eq!(
        pool.lease_count(),
        1,
        "the future kept its lease after it was polled outside the pool"
    );
    drop(draining);
    timeout(TIMEOUT, server.shutdown())
        .await
        .expect("another caller could not finish the shutdown");

    assert_eq!(server.status(), ServerStatus::Stopped);
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("a shutdown future that left its worker kept the pool alive")
        .expect("pool shutdown succeeds");
    drop(moved);
}

/// Holds a synchronous callback of the server until the test lets it go on. Dropping the
/// test's end lets it go on as well, and so does [`TIMEOUT`]: a failing test may be unwinding
/// through the very value that is held here, with its end of the gate still alive.
struct Gate {
    reached: mpsc::UnboundedSender<()>,
    pass: Mutex<std_mpsc::Receiver<()>>,
}

impl Gate {
    fn new() -> (Self, mpsc::UnboundedReceiver<()>, std_mpsc::Sender<()>) {
        let (reached, reached_rx) = mpsc::unbounded_channel();
        let (pass_tx, pass) = std_mpsc::channel();
        let gate = Self {
            reached,
            pass: Mutex::new(pass),
        };
        (gate, reached_rx, pass_tx)
    }

    fn hold(&self) {
        let _ = self.reached.send(());
        let _ = self.pass.lock().unwrap().recv_timeout(TIMEOUT);
    }
}

/// Holds `Server::start` inside a middleware, and the rollback of a failed start as well if
/// the test asks for it.
struct PausedStart {
    start: Gate,
    rollback: Option<Gate>,
}

impl Middleware for PausedStart {
    fn start(&self, _server: &ServerInfo) -> HandlerResult {
        self.start.hold();
        Ok(())
    }

    fn shutdown(&self, _server: &ServerInfo) {
        if let Some(rollback) = &self.rollback {
            rollback.hold();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_task_awaiting_the_shutdown_of_a_starting_server_survives_the_rollback() {
    let pool = WorkerPool::new(1).expect("pool builds");
    let (gate, mut entered, leave) = Gate::new();
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .middleware(PausedStart {
            start: gate,
            rollback: None,
        })
        .build()
        .expect("server builds");
    let starting = server.clone();
    let start = tokio::task::spawn_blocking(move || starting.start());
    timeout(TIMEOUT, entered.recv())
        .await
        .expect("the start never reached the middleware")
        .expect("the start never reached the middleware");

    // The server is still starting when a task on a worker asks for its shutdown.
    let waiter = server.clone();
    let (polled_tx, polled_rx) = oneshot::channel();
    let (done_tx, done_rx) = oneshot::channel();
    pool.spawn_on(0, async move {
        await_after_registered(waiter.shutdown(), polled_tx).await;
        let _ = done_tx.send(waiter.status());
    })
    .expect("spawn_on succeeds");
    timeout(TIMEOUT, polled_rx)
        .await
        .expect("the worker never polled the shutdown")
        .expect("the worker dropped the shutdown");

    assert_eq!(
        pool.lease_count(),
        2,
        "the shutdown caller on a worker holds no lease besides the one of the start"
    );

    // The start rolls back, and from then on only the waiter can keep the workers alive.
    pool.close();
    leave.send(()).expect("the start left the middleware early");
    let started = timeout(TIMEOUT, start)
        .await
        .expect("start did not return")
        .expect("start panicked");

    assert!(
        started.is_err(),
        "a shutdown during startup must fail the start, got {started:?}"
    );
    let status = timeout(TIMEOUT, done_rx)
        .await
        .expect("the shutdown on the worker never finished")
        .expect("the workers stopped before the shutdown caller on one of them resumed");
    assert_eq!(status, ServerStatus::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_that_rolls_back_does_not_overtake_a_shutdown_caller_taking_its_lease() {
    let pool = WorkerPool::new(1).expect("pool builds");
    let (start_gate, mut start_reached, start_pass) = Gate::new();
    let (rollback_gate, mut rollback_reached, rollback_pass) = Gate::new();
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .middleware(PausedStart {
            start: start_gate,
            rollback: Some(rollback_gate),
        })
        .build()
        .expect("server builds");
    let starting = server.clone();
    let start = tokio::task::spawn_blocking(move || starting.start());
    timeout(TIMEOUT, start_reached.recv())
        .await
        .expect("the start never reached the middleware")
        .expect("the start never reached the middleware");

    // A thread of its own holds the server's pool handle, which a shutdown caller locks after
    // the lifecycle and before it asks the pool for a lease.
    let holding = server.clone();
    let (held_tx, held_rx) = oneshot::channel();
    let (unlock_tx, unlock_rx) = std_mpsc::channel::<()>();
    let holder = thread::spawn(move || {
        let handle = holding.inner.worker_pool.lock().unwrap();
        let _ = held_tx.send(());
        let _ = unlock_rx.recv();
        drop(handle);
    });
    timeout(TIMEOUT, held_rx)
        .await
        .expect("the pool handle was never locked")
        .expect("the pool handle was never locked");

    // The caller on the worker stops there, in the middle of its first poll, holding the
    // lifecycle lock. Nothing else takes that lock at this point.
    let waiter = server.clone();
    let (polled_tx, polled_rx) = oneshot::channel();
    let (done_tx, done_rx) = oneshot::channel();
    pool.spawn_on(0, async move {
        await_after_registered(waiter.shutdown(), polled_tx).await;
        let _ = done_tx.send(waiter.status());
    })
    .expect("spawn_on succeeds");
    let deadline = Instant::now() + TIMEOUT;
    while server.inner.info.lifecycle.try_lock().is_ok() {
        assert!(
            Instant::now() < deadline,
            "the shutdown caller never took the lifecycle lock"
        );
        sleep(Duration::from_millis(1)).await;
    }

    // Meanwhile the pool is closed and the start fails. Its rollback is all that is left of it.
    pool.close();
    start_pass
        .send(())
        .expect("the start left the middleware early");
    timeout(TIMEOUT, rollback_reached.recv())
        .await
        .expect("the start never rolled back")
        .expect("the start never rolled back");

    // Only now does the caller get to ask the pool for its lease.
    unlock_tx
        .send(())
        .expect("the pool handle was unlocked early");
    holder
        .join()
        .expect("the thread holding the pool handle panicked");
    timeout(TIMEOUT, polled_rx)
        .await
        .expect("the worker never polled the shutdown")
        .expect("the worker dropped the shutdown");

    assert_eq!(
        pool.lease_count(),
        2,
        "the start gave up its lease while a shutdown caller on a worker was taking one"
    );
    rollback_pass
        .send(())
        .expect("the rollback left the middleware early");
    let started = timeout(TIMEOUT, start)
        .await
        .expect("start did not return")
        .expect("start panicked");

    assert!(started.is_err(), "a closed pool must fail the start");
    let status = timeout(TIMEOUT, done_rx)
        .await
        .expect("the shutdown on the worker never finished")
        .expect("the workers stopped before the shutdown caller on one of them resumed");
    assert_eq!(status, ServerStatus::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_caller_on_a_worker_has_its_lease_before_the_server_has_one() {
    let pool = WorkerPool::new(1).expect("pool builds");
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .build()
        .expect("server builds");

    // The two steps of one poll of `shutdown`, with the test in between: the caller's lease
    // while the server is idle, then the shutdown itself, by which time the server runs.
    let waiter = server.clone();
    let (followed_tx, followed_rx) = oneshot::channel();
    let (resume_tx, resume_rx) = oneshot::channel::<()>();
    let (done_tx, done_rx) = oneshot::channel();
    pool.spawn_on(0, async move {
        let mut lease = None;
        let stopped = waiter.inner.follow_shutdown_caller(&mut lease);
        let _ = followed_tx.send(stopped);
        let _ = resume_rx.await;
        waiter.run_shutdown().await;
        drop(lease);
        let _ = done_tx.send(waiter.status());
    })
    .expect("spawn_on succeeds");
    let stopped = timeout(TIMEOUT, followed_rx)
        .await
        .expect("the worker never ran the task")
        .expect("the worker dropped the task");

    assert!(!stopped, "an idle server was reported as stopped");
    assert_eq!(
        pool.lease_count(),
        1,
        "a shutdown caller on a worker got no lease while the server was idle"
    );

    // From here on the server holds the only pool handle and a lease of its own.
    server.start().expect("server starts");
    drop(pool);
    resume_tx.send(()).expect("the task on the worker is gone");
    let status = timeout(TIMEOUT, done_rx)
        .await
        .expect("the shutdown on the worker never finished")
        .expect("the workers stopped before the shutdown caller on one of them resumed");

    assert_eq!(status, ServerStatus::Stopped);
}

/// A listener whose destruction the test can hold.
struct HeldDrop(Gate);

impl Listener for HeldDrop {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other("held".into())
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        std::future::pending().await
    }
}

impl Drop for HeldDrop {
    fn drop(&mut self) {
        self.0.hold();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_that_interrupts_a_start_waits_for_its_listeners_to_be_dropped() {
    let (start_gate, mut start_reached, start_pass) = Gate::new();
    let (drop_gate, mut drop_reached, drop_pass) = Gate::new();
    let server = Server::builder(LineFilter::default)
        .middleware(PausedStart {
            start: start_gate,
            rollback: None,
        })
        .listener(HeldDrop(drop_gate))
        .build()
        .expect("server builds");
    let starting = server.clone();
    let start = tokio::task::spawn_blocking(move || starting.start());
    timeout(TIMEOUT, start_reached.recv())
        .await
        .expect("the start never reached the middleware")
        .expect("the start never reached the middleware");

    // The shutdown finds the server starting and waits for the start to give up.
    let waiter = server.clone();
    let (polled_tx, polled_rx) = oneshot::channel();
    let (done_tx, mut done_rx) = oneshot::channel();
    tokio::spawn(async move {
        await_after_registered(waiter.shutdown(), polled_tx).await;
        let _ = done_tx.send(waiter.status());
    });
    timeout(TIMEOUT, polled_rx)
        .await
        .expect("the shutdown was never polled")
        .expect("the shutdown was dropped");
    start_pass
        .send(())
        .expect("the start left the middleware early");
    timeout(TIMEOUT, drop_reached.recv())
        .await
        .expect("the interrupted start never dropped its listener")
        .expect("the interrupted start never dropped its listener");

    // The listener is still being dropped, so the start must still hold its startup token,
    // which is what the shutdown waits for.
    assert!(
        !server.inner.tracker.is_empty(),
        "the start released its startup token while one of its listeners was still being dropped"
    );
    assert!(
        matches!(done_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
        "shutdown returned while a listener of the start it interrupted was still being dropped"
    );
    drop_pass.send(()).expect("the listener was dropped early");
    let started = timeout(TIMEOUT, start)
        .await
        .expect("start did not return")
        .expect("start panicked");

    assert!(
        matches!(started, Err(Error::NotRunning)),
        "a shutdown during startup must fail the start, got {started:?}"
    );
    let status = timeout(TIMEOUT, done_rx)
        .await
        .expect("the shutdown never finished")
        .expect("the shutdown was dropped");
    assert_eq!(status, ServerStatus::Stopped);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pool_closed_under_a_start_and_a_shutdown_caller_on_a_worker_leaves_the_server_stopped() {
    let pool = WorkerPool::new(1).expect("pool builds");
    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .build()
        .expect("server builds");

    // A thread of its own holds the server's pool handle, which both a start and a shutdown
    // caller on a worker lock on their way.
    let holding = server.clone();
    let (held_tx, held_rx) = oneshot::channel();
    let (unlock_tx, unlock_rx) = std_mpsc::channel::<()>();
    let holder = thread::spawn(move || {
        let handle = holding.inner.worker_pool.lock().unwrap();
        let _ = held_tx.send(());
        let _ = unlock_rx.recv();
        drop(handle);
    });
    timeout(TIMEOUT, held_rx)
        .await
        .expect("the pool handle was never locked")
        .expect("the pool handle was never locked");

    // The start gets as far as the pool handle: it has announced itself or holds the lifecycle
    // lock, but has no lease yet.
    let starting = server.clone();
    let start = tokio::task::spawn_blocking(move || starting.start());
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match server.inner.info.lifecycle.try_lock() {
            Ok(lifecycle) if !matches!(*lifecycle, Lifecycle::Starting) => {}
            _ => break,
        }

        assert!(
            Instant::now() < deadline,
            "the start never reached the pool handle"
        );
        sleep(Duration::from_millis(1)).await;
    }

    // A task on the worker asks for the shutdown and stops behind the same locks, in the
    // middle of its first poll.
    let waiter = server.clone();
    let (entered_tx, entered_rx) = oneshot::channel();
    let (done_tx, done_rx) = oneshot::channel();
    pool.spawn_on(0, async move {
        let _ = entered_tx.send(());
        waiter.shutdown().await;
        let _ = done_tx.send(waiter.status());
    })
    .expect("spawn_on succeeds");
    timeout(TIMEOUT, entered_rx)
        .await
        .expect("the worker never ran the task")
        .expect("the worker dropped the task");
    let deadline = Instant::now() + TIMEOUT;
    while server.inner.info.lifecycle.try_lock().is_ok() {
        assert!(
            Instant::now() < deadline,
            "neither the start nor the shutdown caller took the lifecycle lock"
        );
        sleep(Duration::from_millis(1)).await;
    }

    // Nothing holds a lease, so closing the pool tells the workers to stop.
    assert_eq!(pool.lease_count(), 0);
    pool.close();
    unlock_tx
        .send(())
        .expect("the pool handle was unlocked early");
    holder
        .join()
        .expect("the thread holding the pool handle panicked");
    let started = timeout(TIMEOUT, start)
        .await
        .expect("start did not return")
        .expect("start panicked");

    assert!(
        matches!(started, Err(Error::WorkerPool(WorkerPoolError::Closed))),
        "a closed pool must fail the start, got {started:?}"
    );
    let status = timeout(TIMEOUT, done_rx)
        .await
        .expect("the shutdown on the worker never finished")
        .expect("the workers stopped with the shutdown caller on one of them still waiting");
    assert_eq!(status, ServerStatus::Stopped);
    assert_eq!(server.status(), ServerStatus::Stopped);
}
