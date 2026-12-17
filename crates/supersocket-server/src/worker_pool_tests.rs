use std::{
    collections::HashSet,
    future::poll_fn,
    pin::{Pin, pin},
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc as std_mpsc,
    },
    task::{Context, Poll},
    thread::{self, ThreadId},
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};

use super::*;

const TIMEOUT: Duration = Duration::from_secs(5);

struct DropFlag {
    dropped: Arc<AtomicBool>,
}

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

struct DropThreadSender(Option<oneshot::Sender<ThreadId>>);

impl Drop for DropThreadSender {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(thread::current().id());
        }
    }
}

struct DropSignal(Option<oneshot::Sender<()>>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

fn build_tracked_pool(
    builder: WorkerPoolBuilder,
    mut hooks: TestHooks,
) -> (WorkerPool, mpsc::UnboundedReceiver<usize>) {
    let (exit_tx, exit_rx) = mpsc::unbounded_channel();
    hooks.on_worker_exit = Some(exit_tx);
    let pool = builder
        .build_inner(Arc::new(hooks))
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

fn drain_available(rx: &mut mpsc::UnboundedReceiver<usize>) -> HashSet<usize> {
    let mut items = HashSet::new();

    while let Ok(worker) = rx.try_recv() {
        items.insert(worker);
    }

    items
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

fn poll_once_pending<F: Future>(mut fut: std::pin::Pin<&mut F>) -> bool {
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    matches!(fut.as_mut().poll(&mut cx), Poll::Pending)
}

#[test]
fn types_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync + 'static>() {}

    assert_send_sync::<WorkerPool>();
    assert_send_sync::<WorkerPoolBuilder>();
    assert_send_sync::<WorkerPoolError>();
    assert_send_sync::<Lease>();
}

#[test]
fn zero_workers_is_rejected() {
    assert!(matches!(
        WorkerPool::new(0),
        Err(WorkerPoolError::InvalidWorkerCount)
    ));
    assert!(matches!(
        WorkerPool::builder().workers(0).build(),
        Err(WorkerPoolError::InvalidWorkerCount)
    ));
}

#[test]
fn thread_name_with_interior_nul_is_rejected() {
    let result = WorkerPool::builder()
        .workers(1)
        .thread_name("bad\0prefix")
        .build();
    assert!(matches!(
        result,
        Err(WorkerPoolError::SpawnThread { worker: 0, .. })
    ));
}

#[test]
#[should_panic(expected = "global_queue_interval must be greater than 0")]
fn zero_global_queue_interval_panics() {
    let _ = WorkerPool::builder().global_queue_interval(0);
}

#[test]
#[should_panic(expected = "event_interval must be greater than 0")]
fn zero_event_interval_panics() {
    let _ = WorkerPool::builder().event_interval(0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_builder_custom_names_and_unstable_knobs() {
    let default_pool = WorkerPool::builder().build().expect("default pool builds");
    assert!(default_pool.workers() >= 1);

    let (name_tx, name_rx) = oneshot::channel();
    default_pool
        .spawn_on(0, async move {
            let name = thread::current().name().unwrap_or_default().to_owned();
            let _ = name_tx.send(name);
        })
        .expect("spawn on default pool");

    let default_name = timeout(TIMEOUT, name_rx)
        .await
        .expect("timed out reading default thread name")
        .expect("name sender dropped");
    assert_eq!(default_name, "supersocket-worker-0");
    timeout(TIMEOUT, default_pool.shutdown())
        .await
        .expect("timed out shutting down default pool")
        .expect("shutdown succeeds");

    let custom_pool = WorkerPool::builder()
        .workers(3)
        .thread_name("custom-pool")
        .global_queue_interval(16)
        .event_interval(31)
        .build()
        .expect("custom pool builds");
    assert_eq!(custom_pool.workers(), 3);

    for worker in 0..3 {
        let (tx, rx) = oneshot::channel();
        custom_pool
            .spawn_on(worker, async move {
                let name = thread::current().name().unwrap_or_default().to_owned();
                let _ = tx.send(name);
            })
            .expect("spawn on custom worker");

        let name = timeout(TIMEOUT, rx)
            .await
            .expect("timed out reading custom thread name")
            .expect("sender dropped");
        assert_eq!(name, format!("custom-pool-{worker}"));
    }

    timeout(TIMEOUT, custom_pool.shutdown())
        .await
        .expect("timed out shutting down custom pool")
        .expect("custom shutdown succeeds");
}

/// Counts its polls and wakes itself each time, so the worker's own queue never runs empty.
struct Busy {
    polls: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
}

impl Future for Busy {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.stop.load(Ordering::SeqCst) {
            return Poll::Ready(());
        }

        self.polls.fetch_add(1, Ordering::SeqCst);
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// Wakes itself once, which puts the task at the back of the worker's own queue.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }

        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

/// For each of `rounds` tasks spawned onto a busy worker from another thread, how many polls of
/// the worker's own tasks ran before the spawned task started.
///
/// Like a session woken by a send or broadcast from another worker, or a connection handed over
/// by the accept loop, such a task waits in the worker's global queue, which a worker with work
/// of its own checks every `global_queue_interval` polls.
async fn remote_task_delays(pool: &WorkerPool, rounds: usize) -> Vec<usize> {
    let polls = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    for _ in 0..4 {
        let busy = Busy {
            polls: Arc::clone(&polls),
            stop: Arc::clone(&stop),
        };
        pool.spawn_on(0, busy).expect("spawn busy task");
    }

    let handle = pool.handle(0).clone();
    let (delays_tx, delays_rx) = oneshot::channel();
    let measure = async move {
        let mut delays = Vec::with_capacity(rounds);
        for round in 0..rounds {
            // A different number of turns each round spawns at another point of the cycle.
            for _ in 0..round % 7 + 1 {
                YieldOnce(false).await;
            }

            let (ran_tx, ran_rx) = oneshot::channel();
            let ran_polls = Arc::clone(&polls);
            let remote = async move {
                let _ = ran_tx.send(ran_polls.load(Ordering::SeqCst));
            };

            // The worker stays in this poll until the other thread has spawned the task, so no
            // busy task runs in between.
            {
                let handle = &handle;
                thread::scope(|scope| {
                    scope.spawn(move || drop(handle.spawn(remote)));
                });
            }

            let spawned = polls.load(Ordering::SeqCst);
            let ran = ran_rx.await.expect("remote task ran");
            delays.push(ran - spawned);
        }

        stop.store(true, Ordering::SeqCst);
        let _ = delays_tx.send(delays);
    };
    pool.spawn_on(0, measure).expect("spawn measuring task");

    timeout(TIMEOUT, delays_rx)
        .await
        .expect("timed out measuring")
        .expect("measuring task dropped")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn busy_worker_starts_tasks_from_other_threads_within_eight_polls() {
    let pool = WorkerPool::builder()
        .workers(1)
        .build()
        .expect("pool builds");

    let delays = remote_task_delays(&pool, 64).await;

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool")
        .expect("shutdown succeeds");

    // The pool's docs and both READMEs state 8.
    assert_eq!(DEFAULT_GLOBAL_QUEUE_INTERVAL, 8);
    let longest = delays.iter().copied().max().unwrap_or_default();
    assert!(
        longest <= DEFAULT_GLOBAL_QUEUE_INTERVAL as usize,
        "a task spawned from another thread waited for {longest} polls: {delays:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_default_interval_lets_tasks_from_other_threads_wait_longer() {
    let pool = WorkerPool::builder()
        .workers(1)
        .global_queue_interval(31)
        .build()
        .expect("pool builds");

    let delays = remote_task_delays(&pool, 64).await;

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool")
        .expect("shutdown succeeds");

    // Shows that the measurement sees the interval at all.
    let longest = delays.iter().copied().max().unwrap_or_default();
    assert!(
        longest > 2 * DEFAULT_GLOBAL_QUEUE_INTERVAL as usize,
        "with an interval of 31, the longest wait was only {longest} polls: {delays:?}"
    );
}

#[test]
fn startup_rollback_on_runtime_build_failure() {
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let (exit_tx, mut exit_rx) = mpsc::unbounded_channel();
    let hooks = Arc::new(TestHooks {
        fail_runtime_build_on: Some(2),
        on_worker_started: Some(started_tx),
        on_worker_exit: Some(exit_tx),
        ..Default::default()
    });

    let err = WorkerPool::builder()
        .workers(4)
        .build_inner(hooks)
        .expect_err("runtime build failure on worker 2 must fail startup");

    assert!(matches!(
        err,
        WorkerPoolError::BuildRuntime { worker: 2, .. }
    ));

    // Because `build()` stops and joins all already-started threads before returning, both
    // startup and exit notifications are already buffered without waiting.
    let started = drain_available(&mut started_rx);
    let exited = drain_available(&mut exit_rx);
    assert_eq!(started, HashSet::from([0, 1]));
    assert_eq!(exited, HashSet::from([0, 1, 2]));
}

#[test]
fn startup_rollback_on_thread_spawn_failure() {
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let (exit_tx, mut exit_rx) = mpsc::unbounded_channel();
    let hooks = Arc::new(TestHooks {
        fail_thread_spawn_on: Some(2),
        on_worker_started: Some(started_tx),
        on_worker_exit: Some(exit_tx),
        ..Default::default()
    });

    let err = WorkerPool::builder()
        .workers(4)
        .build_inner(hooks)
        .expect_err("thread spawn failure on worker 2 must fail startup");

    assert!(matches!(
        err,
        WorkerPoolError::SpawnThread { worker: 2, .. }
    ));

    let started = drain_available(&mut started_rx);
    let exited = drain_available(&mut exit_rx);
    assert_eq!(started, HashSet::from([0, 1]));
    assert_eq!(exited, HashSet::from([0, 1]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tasks_run_on_distinct_threads_and_round_robin_is_even() {
    let pool = WorkerPool::new(4).expect("pool builds");
    let other_pool = WorkerPool::new(1).expect("other pool builds");
    assert_eq!(pool.current_worker(), None);

    let mut counts = [0usize; 4];
    for i in 0..16 {
        let worker = pool.next_worker();
        assert_eq!(worker, i % 4);
        counts[worker] += 1;
    }

    assert_eq!(counts, [4, 4, 4, 4]);

    let mut thread_ids = HashSet::new();
    for worker in 0..4 {
        let (tx, rx) = oneshot::channel();
        let pool_ref = pool.clone();
        let other_ref = other_pool.clone();
        pool.spawn_on(worker, async move {
            let tid = thread::current().id();
            let own = pool_ref.current_worker();
            let foreign = other_ref.current_worker();
            let _ = tx.send((tid, own, foreign));
        })
        .expect("spawn_on succeeds");

        let (tid, own, foreign) = timeout(TIMEOUT, rx)
            .await
            .expect("timed out waiting for worker task")
            .expect("worker task dropped sender");
        assert_eq!(own, Some(worker));
        assert_eq!(foreign, None);
        assert!(
            thread_ids.insert(tid),
            "workers must run on distinct threads"
        );

        // Verify `handle(worker)` targets the exact same worker thread.
        let (handle_tx, handle_rx) = oneshot::channel();
        pool.handle(worker).spawn(async move {
            let _ = handle_tx.send(thread::current().id());
        });
        let handle_tid = timeout(TIMEOUT, handle_rx)
            .await
            .expect("timed out waiting for handle spawn")
            .expect("handle task dropped sender");
        assert_eq!(handle_tid, tid);
    }

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool")
        .expect("pool shutdown succeeds");
    timeout(TIMEOUT, other_pool.shutdown())
        .await
        .expect("timed out shutting down other pool")
        .expect("other pool shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timers_and_tcp_io_work_on_worker() {
    let pool = WorkerPool::new(2).expect("pool builds");

    let (done_tx, done_rx) = oneshot::channel();
    pool.spawn_on(0, async move {
        sleep(Duration::from_millis(10)).await;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind listener on worker");
        let addr = listener.local_addr().expect("local_addr");

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut buf = [0u8; 5];
            socket.read_exact(&mut buf).await.expect("read");
            socket.write_all(&buf).await.expect("write");
        });

        let mut client = TcpStream::connect(addr).await.expect("connect");
        client.write_all(b"hello").await.expect("client write");
        let mut reply = [0u8; 5];
        client.read_exact(&mut reply).await.expect("client read");
        server.await.expect("server task succeeds");

        let _ = done_tx.send(reply);
    })
    .expect("spawn_on succeeds");

    let reply = timeout(TIMEOUT, done_rx)
        .await
        .expect("timed out waiting for timer + TCP I/O on worker")
        .expect("task sender dropped");
    assert_eq!(&reply, b"hello");

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool")
        .expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_last_handle_stops_workers_and_drops_tasks_on_worker_thread() {
    let (pool, mut exit_rx) =
        build_tracked_pool(WorkerPool::builder().workers(2), TestHooks::default());
    let (started_tx, started_rx) = oneshot::channel();
    let (dropped_on_tx, dropped_on_rx) = oneshot::channel();

    pool.spawn_on(0, async move {
        let _guard = DropThreadSender(Some(dropped_on_tx));
        let _ = started_tx.send(thread::current().id());
        std::future::pending::<()>().await;
    })
    .expect("spawn pending task");

    let worker_tid = timeout(TIMEOUT, started_rx)
        .await
        .expect("timed out waiting for task start")
        .expect("started sender dropped");

    // Dropping the last `WorkerPool` handle stops all workers without calling `close()` or
    // `shutdown()`, and remaining tasks are dropped on their own worker thread.
    drop(pool);

    let drop_tid = timeout(TIMEOUT, dropped_on_rx)
        .await
        .expect("timed out waiting for task drop")
        .expect("drop sender dropped");
    assert_eq!(drop_tid, worker_tid);

    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_last_handle_on_worker_thread_is_safe() {
    let (pool, mut exit_rx) =
        build_tracked_pool(WorkerPool::builder().workers(2), TestHooks::default());
    let (go_tx, go_rx) = oneshot::channel();
    let (dropped_tx, dropped_rx) = oneshot::channel();
    let last_handle = pool.clone();

    pool.spawn_on(0, async move {
        let _ = go_rx.await;
        assert_eq!(last_handle.current_worker(), Some(0));
        drop(last_handle);
        let _ = dropped_tx.send(());
    })
    .expect("spawn_on succeeds");

    // Drop the caller's handle first so the worker task owns the final `WorkerPool` handle.
    drop(pool);
    go_tx.send(()).expect("signal worker task");

    timeout(TIMEOUT, dropped_rx)
        .await
        .expect("timed out waiting for worker to drop last handle")
        .expect("dropped sender dropped");

    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_last_lease_on_worker_thread_is_safe() {
    let (pool, mut exit_rx) =
        build_tracked_pool(WorkerPool::builder().workers(2), TestHooks::default());
    let lease = pool.lease().expect("lease on active pool");
    let (ping_tx, mut ping_rx) = mpsc::channel::<oneshot::Sender<()>>(1);
    let (release_tx, release_rx) = oneshot::channel::<()>();

    pool.spawn_on(0, async move {
        if let Some(pong) = ping_rx.recv().await {
            let _ = pong.send(());
        }

        let _ = release_rx.await;
        drop(lease);
    })
    .expect("spawn_on succeeds");

    // Drop all `WorkerPool` handles while the worker task still holds the sole `Lease`.
    drop(pool);

    // Actively prove the worker is still running while the lease is held.
    let (pong_tx, pong_rx) = oneshot::channel();
    ping_tx.send(pong_tx).await.expect("send ping");
    timeout(TIMEOUT, pong_rx)
        .await
        .expect("timed out waiting for pong while lease held")
        .expect("pong dropped");
    assert!(exit_rx.try_recv().is_err());

    // Now drop the last lease on worker 0 itself.
    release_tx.send(()).expect("signal lease drop");

    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tcp_stream_outlives_pool_handles_via_lease() {
    let (pool, mut exit_rx) =
        build_tracked_pool(WorkerPool::builder().workers(2), TestHooks::default());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener on caller runtime");
    let addr = listener.local_addr().expect("local_addr");

    let peer_task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut buf = [0u8; 4];

        for _ in 0..3 {
            socket.read_exact(&mut buf).await.expect("peer read");
            socket.write_all(&buf).await.expect("peer write");
        }
    });

    // Connect the `TcpStream` inside worker 0 so it registers with worker 0's I/O reactor,
    // then hand the live stream plus a `Lease` back to the caller's multi-thread runtime.
    let lease = pool.lease().expect("lease on active pool");
    let (stream_tx, stream_rx) = oneshot::channel();
    pool.spawn_on(0, async move {
        let stream = TcpStream::connect(addr).await.expect("connect from worker");
        let _ = stream_tx.send(stream);
    })
    .expect("spawn_on succeeds");

    let mut stream = timeout(TIMEOUT, stream_rx)
        .await
        .expect("timed out receiving worker TcpStream")
        .expect("stream sender dropped");

    // Drop every `WorkerPool` handle: only `lease` keeps the pool alive.
    drop(pool);

    for msg in [b"one!", b"two!", b"thr!"] {
        timeout(TIMEOUT, stream.write_all(msg))
            .await
            .expect("timed out writing to worker-owned TcpStream")
            .expect("write succeeds");
        let mut reply = [0u8; 4];
        timeout(TIMEOUT, stream.read_exact(&mut reply))
            .await
            .expect("timed out reading from worker-owned TcpStream")
            .expect("read succeeds");
        assert_eq!(&reply, msg);
    }

    timeout(TIMEOUT, peer_task)
        .await
        .expect("timed out waiting for peer task")
        .expect("peer task panicked");
    assert!(
        exit_rx.try_recv().is_err(),
        "workers must remain alive while lease is held"
    );

    drop(stream);
    drop(lease);

    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_called_from_worker_returns_error_without_closing() {
    let pool = WorkerPool::new(2).expect("pool builds");
    let other_pool = WorkerPool::new(1).expect("other pool builds");

    let (res_tx, res_rx) = oneshot::channel();
    let pool_for_worker = pool.clone();
    let other_for_worker = other_pool.clone();
    pool.spawn_on(0, async move {
        let own_res = pool_for_worker.shutdown().await;
        // Shutting down a *different* pool from this worker is permitted.
        let other_res = other_for_worker.shutdown().await;
        let _ = res_tx.send((own_res, other_res));
    })
    .expect("spawn_on succeeds");

    let (own_res, other_res) = timeout(TIMEOUT, res_rx)
        .await
        .expect("timed out waiting for worker shutdown checks")
        .expect("result sender dropped");
    assert!(matches!(own_res, Err(WorkerPoolError::CalledFromWorker)));
    assert!(other_res.is_ok());

    // Calling `shutdown()` from a worker must not close the pool.
    let (ping_tx, ping_rx) = oneshot::channel();
    pool.spawn_on(0, async move {
        let _ = ping_tx.send(());
    })
    .expect("pool remains open after CalledFromWorker");
    timeout(TIMEOUT, ping_rx)
        .await
        .expect("timed out waiting for task after CalledFromWorker")
        .expect("ping sender dropped");

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool")
        .expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_waits_for_lease_supports_multiple_callers_and_dropped_future() {
    let (pool, mut exit_rx) =
        build_tracked_pool(WorkerPool::builder().workers(2), TestHooks::default());
    let lease = pool.lease().expect("lease on active pool");
    let lease_clone = lease.clone();

    let (ping_tx, mut ping_rx) = mpsc::channel::<oneshot::Sender<()>>(1);
    pool.spawn_on(0, async move {
        while let Some(pong) = ping_rx.recv().await {
            let _ = pong.send(());
        }
    })
    .expect("spawn liveness task");

    let p1 = pool.clone();
    let p2 = pool.clone();
    let p3 = pool.clone();

    // Register one `shutdown()` caller and drop its future before release to verify cancellation
    // leaves the pool closing and does not disturb other waiters.
    {
        let mut fut1 = pin!(async move { p1.shutdown().await });
        assert!(poll_once_pending(fut1.as_mut()));
    }

    // Park two concurrent `shutdown()` tasks on real Tokio wakers while leases are still held.
    let (reg2_tx, reg2_rx) = oneshot::channel();
    let (reg3_tx, reg3_rx) = oneshot::channel();
    let task2 = tokio::spawn(await_after_registered(
        async move { p2.shutdown().await },
        reg2_tx,
    ));
    let task3 = tokio::spawn(await_after_registered(
        async move { p3.shutdown().await },
        reg3_tx,
    ));

    timeout(TIMEOUT, reg2_rx)
        .await
        .expect("timed out waiting for shutdown waiter 2 to register")
        .expect("waiter 2 returned early while leases held");
    timeout(TIMEOUT, reg3_rx)
        .await
        .expect("timed out waiting for shutdown waiter 3 to register")
        .expect("waiter 3 returned early while leases held");

    // Dropping only one of two leases must keep the workers alive and both waiters pending.
    drop(lease_clone);
    let (pong_tx, pong_rx) = oneshot::channel();
    ping_tx.send(pong_tx).await.expect("send ping");
    timeout(TIMEOUT, pong_rx)
        .await
        .expect("worker must remain active while second lease is held")
        .expect("pong dropped");
    assert!(!task2.is_finished());
    assert!(!task3.is_finished());
    assert!(exit_rx.try_recv().is_err());

    // Releasing the final lease lets every remaining `shutdown()` waiter complete.
    drop(lease);

    let (r2, r3) = timeout(TIMEOUT, async { tokio::join!(task2, task3) })
        .await
        .expect("timed out waiting for concurrent shutdown callers");
    assert!(r2.expect("shutdown task 2 panicked").is_ok());
    assert!(r3.expect("shutdown task 3 panicked").is_ok());

    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));

    // A subsequent shutdown call after all workers exited returns immediately.
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("subsequent shutdown timed out")
        .expect("subsequent shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_rejects_spawn_and_drops_task_without_running() {
    let pool = WorkerPool::new(2).expect("pool builds");
    let lease = pool.lease().expect("lease on active pool");

    // Close twice to verify idempotency, even while a lease keeps workers alive.
    pool.close();
    pool.close();

    let ran = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let ran_task = Arc::clone(&ran);
    let drop_flag = DropFlag {
        dropped: Arc::clone(&dropped),
    };
    // Also capture a pool clone and lease inside the rejected future to verify dropping `task`
    // after rejection does not deadlock on `lifecycle`.
    let captured_pool = pool.clone();
    let captured_lease = lease.clone();

    let err = pool.spawn_on(0, async move {
        let _keep = (drop_flag, captured_pool, captured_lease);
        ran_task.store(true, Ordering::SeqCst);
    });

    assert!(matches!(err, Err(WorkerPoolError::Closed)));
    assert!(dropped.load(Ordering::SeqCst));
    assert!(!ran.load(Ordering::SeqCst));

    drop(lease);
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down closed pool")
        .expect("shutdown succeeds");

    // Spawning after workers have exited also returns `Closed` and drops the task immediately.
    let ran_after = Arc::new(AtomicBool::new(false));
    let dropped_after = Arc::new(AtomicBool::new(false));
    let ran_after_task = Arc::clone(&ran_after);
    let drop_after_flag = DropFlag {
        dropped: Arc::clone(&dropped_after),
    };
    let err_after = pool.spawn_on(0, async move {
        let _flag = drop_after_flag;
        ran_after_task.store(true, Ordering::SeqCst);
    });
    assert!(matches!(err_after, Err(WorkerPoolError::Closed)));
    assert!(dropped_after.load(Ordering::SeqCst));
    assert!(!ran_after.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_from_worker_thread_is_safe() {
    let (pool, mut exit_rx) =
        build_tracked_pool(WorkerPool::builder().workers(2), TestHooks::default());
    let (closed_tx, closed_rx) = oneshot::channel();
    let pool_for_worker = pool.clone();

    pool.spawn_on(0, async move {
        pool_for_worker.close();
        let _ = closed_tx.send(());
    })
    .expect("spawn_on succeeds");

    timeout(TIMEOUT, closed_rx)
        .await
        .expect("timed out waiting for close from worker")
        .expect("closed sender dropped");

    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_holding_pool_handle_does_not_prevent_close_from_stopping_pool() {
    let (pool, mut exit_rx) =
        build_tracked_pool(WorkerPool::builder().workers(2), TestHooks::default());
    let (started_tx, started_rx) = oneshot::channel();
    let (dropped_tx, dropped_rx) = oneshot::channel();
    let held_handle = pool.clone();

    pool.spawn_on(0, async move {
        let _held = held_handle;
        let _drop_signal = DropSignal(Some(dropped_tx));
        let _ = started_tx.send(());
        std::future::pending::<()>().await;
    })
    .expect("spawn task holding pool handle");

    timeout(TIMEOUT, started_rx)
        .await
        .expect("timed out waiting for task start")
        .expect("started sender dropped");

    // Calling `close()` stops the pool even while the task holds a `WorkerPool` handle.
    pool.close();

    timeout(TIMEOUT, dropped_rx)
        .await
        .expect("timed out waiting for task holding pool handle to drop")
        .expect("dropped sender dropped");

    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_panic_enters_failed_state_while_other_workers_continue() {
    let (panic_tx, panic_rx) = oneshot::channel();
    let mut faults = HashMap::new();
    faults.insert(0, WorkerFault::Panic(panic_rx));
    let hooks = TestHooks {
        faults: Mutex::new(faults),
        ..Default::default()
    };

    let (pool, mut exit_rx) = build_tracked_pool(WorkerPool::builder().workers(2), hooks);
    assert!(!pool.is_failed());

    // Start a task on worker 1 to prove it remains alive after worker 0 panics.
    let (ping_tx, mut ping_rx) = mpsc::channel::<oneshot::Sender<()>>(1);
    pool.spawn_on(1, async move {
        while let Some(pong) = ping_rx.recv().await {
            let _ = pong.send(());
        }
    })
    .expect("spawn task on surviving worker");

    // Register a `failed()` waiter on a real task waker before triggering the fault.
    let (reg_tx, reg_rx) = oneshot::channel();
    let waiter_pool = pool.clone();
    let failed_waiter = tokio::spawn(await_after_registered(
        async move { waiter_pool.failed().await },
        reg_tx,
    ));
    timeout(TIMEOUT, reg_rx)
        .await
        .expect("timed out waiting for failed() waiter to register")
        .expect("failed() resolved before worker fault");

    panic_tx.send(()).expect("trigger worker 0 panic");

    timeout(TIMEOUT, failed_waiter)
        .await
        .expect("timed out waiting for failed() notification")
        .expect("failed waiter panicked");
    assert!(pool.is_failed());

    // Future callers of `failed()` also complete immediately.
    timeout(TIMEOUT, pool.failed())
        .await
        .expect("subsequent failed() must resolve immediately");

    // Worker 0 exited.
    let exited_worker = timeout(TIMEOUT, exit_rx.recv())
        .await
        .expect("timed out waiting for panicked worker exit")
        .expect("exit channel closed");
    assert_eq!(exited_worker, 0);

    // `spawn_on` rejects new tasks with `Failed` and drops them without running.
    let ran = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let ran_task = Arc::clone(&ran);
    let drop_flag = DropFlag {
        dropped: Arc::clone(&dropped),
    };
    let err = pool.spawn_on(1, async move {
        let _flag = drop_flag;
        ran_task.store(true, Ordering::SeqCst);
    });
    assert!(matches!(err, Err(WorkerPoolError::Failed)));
    assert!(dropped.load(Ordering::SeqCst));
    assert!(!ran.load(Ordering::SeqCst));

    // Worker 1 is still alive and serving its running task until the normal exit condition.
    let (pong_tx, pong_rx) = oneshot::channel();
    ping_tx.send(pong_tx).await.expect("send ping to worker 1");
    timeout(TIMEOUT, pong_rx)
        .await
        .expect("surviving worker 1 stopped unexpectedly")
        .expect("pong dropped");
    assert!(exit_rx.try_recv().is_err());

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool after worker panic")
        .expect("shutdown succeeds");

    let remaining_exited = timeout(TIMEOUT, exit_rx.recv())
        .await
        .expect("timed out waiting for worker 1 exit")
        .expect("exit channel closed");
    assert_eq!(remaining_exited, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_early_return_enters_failed_state_while_other_workers_continue() {
    let (early_tx, early_rx) = oneshot::channel();
    let mut faults = HashMap::new();
    faults.insert(0, WorkerFault::EarlyReturn(early_rx));
    let hooks = TestHooks {
        faults: Mutex::new(faults),
        ..Default::default()
    };

    let (pool, mut exit_rx) = build_tracked_pool(WorkerPool::builder().workers(2), hooks);
    let (ping_tx, mut ping_rx) = mpsc::channel::<oneshot::Sender<()>>(1);
    pool.spawn_on(1, async move {
        while let Some(pong) = ping_rx.recv().await {
            let _ = pong.send(());
        }
    })
    .expect("spawn task on surviving worker");

    let (reg_tx, reg_rx) = oneshot::channel();
    let waiter_pool = pool.clone();
    let failed_waiter = tokio::spawn(await_after_registered(
        async move { waiter_pool.failed().await },
        reg_tx,
    ));
    timeout(TIMEOUT, reg_rx)
        .await
        .expect("timed out waiting for failed() waiter to register")
        .expect("failed() resolved before early return");

    early_tx.send(()).expect("trigger worker 0 early return");

    timeout(TIMEOUT, failed_waiter)
        .await
        .expect("timed out waiting for failed() after early return")
        .expect("failed waiter panicked");
    assert!(pool.is_failed());
    timeout(TIMEOUT, pool.failed())
        .await
        .expect("future failed() call must resolve immediately");

    assert!(matches!(
        pool.spawn_on(1, async {}),
        Err(WorkerPoolError::Failed)
    ));

    let exited_worker = timeout(TIMEOUT, exit_rx.recv())
        .await
        .expect("timed out waiting for early-returning worker exit")
        .expect("exit channel closed");
    assert_eq!(exited_worker, 0);

    // Worker 1 continues running until normal shutdown.
    let (pong_tx, pong_rx) = oneshot::channel();
    ping_tx.send(pong_tx).await.expect("send ping to worker 1");
    timeout(TIMEOUT, pong_rx)
        .await
        .expect("worker 1 should still be alive")
        .expect("pong dropped");
    assert!(exit_rx.try_recv().is_err());

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool after early return")
        .expect("shutdown succeeds");

    let remaining_exited = timeout(TIMEOUT, exit_rx.recv())
        .await
        .expect("timed out waiting for worker 1 exit")
        .expect("exit channel closed");
    assert_eq!(remaining_exited, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_panic_is_not_a_worker_failure() {
    let pool = WorkerPool::new(1).expect("pool builds");
    let (unwound_tx, unwound_rx) = oneshot::channel();

    pool.spawn_on(0, async move {
        let _guard = DropSignal(Some(unwound_tx));
        panic!("expected spawned task panic");
    })
    .expect("spawn panicking task");

    timeout(TIMEOUT, unwound_rx)
        .await
        .expect("timed out waiting for panicking task to unwind")
        .expect("unwind sender dropped");

    assert!(!pool.is_failed());

    // Worker 0 still executes subsequent tasks normally and `failed()` remains pending.
    let (ok_tx, ok_rx) = oneshot::channel();
    pool.spawn_on(0, async move {
        let _ = ok_tx.send(());
    })
    .expect("spawn after task panic");

    let mut failed_fut = pin!(pool.failed());
    timeout(TIMEOUT, ok_rx)
        .await
        .expect("timed out waiting for subsequent task on worker 0")
        .expect("ok sender dropped");
    assert!(poll_once_pending(failed_fut.as_mut()));
    assert!(!pool.is_failed());

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool after task panic")
        .expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_task_does_not_hang_worker_exit() {
    let (pool, mut exit_rx) =
        build_tracked_pool(WorkerPool::builder().workers(1), TestHooks::default());
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = std_mpsc::channel::<()>();

    pool.spawn_on(0, async move {
        tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        });
    })
    .expect("spawn task that launches blocking work");

    timeout(TIMEOUT, started_rx)
        .await
        .expect("timed out waiting for blocking task to start")
        .expect("started sender dropped");

    // Shutdown must complete even while the blocking task is still blocked on `release_rx`.
    let shutdown_result = timeout(TIMEOUT, pool.shutdown()).await;

    // Release the detached blocking thread before asserting so it always exits cleanly.
    let _ = release_tx.send(());

    shutdown_result
        .expect("timed out waiting for shutdown with stuck blocking task")
        .expect("shutdown succeeds");

    let exited = expect_all_exits(&mut exit_rx, 1).await;
    assert_eq!(exited, HashSet::from([0]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_completes_when_all_workers_already_died() {
    let (panic_tx, panic_rx) = oneshot::channel();
    let mut faults = HashMap::new();
    faults.insert(0, WorkerFault::Panic(panic_rx));
    let hooks = TestHooks {
        faults: Mutex::new(faults),
        ..Default::default()
    };

    let (pool, mut exit_rx) = build_tracked_pool(WorkerPool::builder().workers(1), hooks);
    panic_tx.send(()).expect("trigger sole worker panic");

    timeout(TIMEOUT, pool.failed())
        .await
        .expect("timed out waiting for failed()");
    let exited = expect_all_exits(&mut exit_rx, 1).await;
    assert_eq!(exited, HashSet::from([0]));

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("shutdown must not hang when all workers already died")
        .expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_panic_while_closed_with_active_lease_still_marks_failed() {
    let (panic_tx, panic_rx) = oneshot::channel();
    let mut faults = HashMap::new();
    faults.insert(0, WorkerFault::Panic(panic_rx));
    let hooks = TestHooks {
        faults: Mutex::new(faults),
        ..Default::default()
    };

    let (pool, mut exit_rx) = build_tracked_pool(WorkerPool::builder().workers(2), hooks);
    let lease = pool.lease().expect("lease on active pool");

    // Closing while a lease is held does not yet ask workers to exit.
    pool.close();
    assert!(!pool.is_failed());

    panic_tx.send(()).expect("trigger worker 0 panic");
    timeout(TIMEOUT, pool.failed())
        .await
        .expect("timed out waiting for failed() while lease held");
    assert!(pool.is_failed());

    let exited_worker = timeout(TIMEOUT, exit_rx.recv())
        .await
        .expect("timed out waiting for panicked worker exit")
        .expect("exit channel closed");
    assert_eq!(exited_worker, 0);

    // Releasing the lease allows the surviving worker to stop and `shutdown()` to finish.
    drop(lease);
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool")
        .expect("shutdown succeeds");

    let remaining = timeout(TIMEOUT, exit_rx.recv())
        .await
        .expect("timed out waiting for remaining worker exit")
        .expect("exit channel closed");
    assert_eq!(remaining, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn debug_and_error_formatting() {
    let builder = WorkerPool::builder().workers(2).thread_name("dbg");
    assert!(format!("{builder:?}").contains("WorkerPoolBuilder"));

    let pool = builder.build().expect("pool builds");
    let dbg = format!("{pool:?}");
    assert!(dbg.contains("WorkerPool"));
    assert!(dbg.contains("workers: 2"));

    assert!(!WorkerPoolError::InvalidWorkerCount.to_string().is_empty());
    assert!(!WorkerPoolError::Closed.to_string().is_empty());
    assert!(!WorkerPoolError::Failed.to_string().is_empty());
    assert!(!WorkerPoolError::CalledFromWorker.to_string().is_empty());

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool")
        .expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lease_fails_when_pool_is_closed_stopped_or_failed() {
    let (pool, mut exit_rx) =
        build_tracked_pool(WorkerPool::builder().workers(2), TestHooks::default());

    let lease = pool.lease().expect("lease succeeds while pool is open");
    pool.close();

    assert!(
        matches!(pool.lease(), Err(WorkerPoolError::Closed)),
        "lease must fail after close while workers still run"
    );

    // Cloning an existing active lease still succeeds and keeps workers alive.
    let cloned = lease.clone();
    drop(lease);
    assert!(exit_rx.try_recv().is_err());

    drop(cloned);
    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down closed pool")
        .expect("shutdown succeeds");
    let exited = expect_all_exits(&mut exit_rx, 2).await;
    assert_eq!(exited, HashSet::from([0, 1]));

    assert!(
        matches!(pool.lease(), Err(WorkerPoolError::Closed)),
        "lease must fail after pool has stopped"
    );

    // Failed pool must also reject new leases.
    let (panic_tx, panic_rx) = oneshot::channel();
    let mut faults = HashMap::new();
    faults.insert(0, WorkerFault::Panic(panic_rx));
    let (failed_pool, _failed_exit_rx) = build_tracked_pool(
        WorkerPool::builder().workers(2),
        TestHooks {
            faults: Mutex::new(faults),
            ..Default::default()
        },
    );
    panic_tx.send(()).expect("trigger worker panic");
    timeout(TIMEOUT, failed_pool.failed())
        .await
        .expect("timed out waiting for pool failure");

    assert!(
        matches!(failed_pool.lease(), Err(WorkerPoolError::Failed)),
        "lease must fail on failed pool"
    );

    timeout(TIMEOUT, failed_pool.shutdown())
        .await
        .expect("timed out shutting down failed pool")
        .expect("failed pool shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lease_taken_on_a_worker_works_on_a_closed_pool_until_the_workers_are_told_to_stop() {
    let (pool, mut exit_rx) =
        build_tracked_pool(WorkerPool::builder().workers(1), TestHooks::default());
    let other = WorkerPool::new(1).expect("pool builds");
    let probe = pool.clone();
    let (foreign_tx, foreign_rx) = oneshot::channel();
    other
        .spawn_on(0, async move {
            let _ = foreign_tx.send(probe.lease_on_worker().is_some());
        })
        .expect("spawn_on succeeds");
    let foreign = timeout(TIMEOUT, foreign_rx)
        .await
        .expect("the other pool never ran the task")
        .expect("the other pool dropped the task");

    assert!(
        pool.lease_on_worker().is_none(),
        "a thread outside the pool got a worker's lease"
    );
    assert!(!foreign, "a worker of another pool got a worker's lease");

    // Closed, and kept running by one lease: `lease` refuses, a worker still gets one.
    let keep = pool.lease().expect("lease succeeds while the pool is open");
    pool.close();
    let probe = pool.clone();
    let (held_tx, held_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let (after_tx, after_rx) = oneshot::channel();
    pool.handle(0).spawn(async move {
        let lease = probe.lease_on_worker();
        let _ = held_tx.send(lease.is_some());
        let _ = release_rx.await;
        drop(lease);

        // That was the last lease of a closed pool, so the workers have been told to stop.
        let _ = after_tx.send(probe.lease_on_worker().is_some());
    });
    let held = timeout(TIMEOUT, held_rx)
        .await
        .expect("the worker never ran the task")
        .expect("the worker dropped the task");

    assert!(
        matches!(pool.lease(), Err(WorkerPoolError::Closed)),
        "lease must fail after close while workers still run"
    );
    assert!(
        held,
        "a worker of a closed pool that still runs got no lease"
    );

    // The lease taken on the worker is now the only one, and the task there still resumes.
    drop(keep);
    assert_eq!(pool.lease_count(), 1);
    release_tx.send(()).expect("the task on the worker is gone");
    let after = timeout(TIMEOUT, after_rx)
        .await
        .expect("the task on the worker never resumed")
        .expect("the workers stopped while a lease taken on one of them remained");

    assert!(!after, "a worker that was told to stop got a lease");
    let exited = expect_all_exits(&mut exit_rx, 1).await;
    assert_eq!(exited, HashSet::from([0]));
    timeout(TIMEOUT, other.shutdown())
        .await
        .expect("timed out shutting down the other pool")
        .expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn poll_fn_sanity_check_for_failed_and_shutdown_futures() {
    // Ensure polling `failed()` and `shutdown()` futures does not rely on any implicit sleep.
    let pool = WorkerPool::new(1).expect("pool builds");
    let mut failed = pin!(pool.failed());
    let pending = poll_fn(|cx| Poll::Ready(failed.as_mut().poll(cx).is_pending())).await;
    assert!(pending);

    timeout(TIMEOUT, pool.shutdown())
        .await
        .expect("timed out shutting down pool")
        .expect("shutdown succeeds");
}

#[test]
fn a_worker_is_taken_only_when_a_connection_was_accepted() {
    let pool = WorkerPool::new(3).expect("pool builds");

    let waiting = pool.poll_next_worker(|worker, _| {
        assert_eq!(worker, 0);
        Poll::<io::Result<()>>::Pending
    });
    let failed = pool.poll_next_worker(|worker, _| {
        assert_eq!(worker, 0);
        Poll::Ready(Err::<(), _>(io::Error::other("accept failed")))
    });
    let accepted = pool.poll_next_worker(|_, _| Poll::Ready(Ok(())));

    assert!(waiting.is_pending());
    assert!(matches!(failed, Poll::Ready(Err(_))));
    assert!(matches!(accepted, Poll::Ready(Ok(((), 0)))));
    assert_eq!(pool.next_worker(), 1);
    assert!(matches!(
        pool.poll_next_worker(|_, _| Poll::Ready(Ok(()))),
        Poll::Ready(Ok(((), 2)))
    ));
    assert_eq!(pool.next_worker(), 0);
}

#[test]
fn listeners_accepting_at_the_same_time_take_each_worker_equally_often() {
    const WORKERS: usize = 4;
    const LISTENERS: usize = 8;
    const CONNECTIONS: usize = 20_000;

    let pool = WorkerPool::new(WORKERS).expect("pool builds");
    let start = Arc::new(Barrier::new(LISTENERS));
    let listeners: Vec<_> = (0..LISTENERS)
        .map(|listener| {
            let pool = pool.clone();
            let start = Arc::clone(&start);
            thread::spawn(move || {
                let mut taken = [0usize; WORKERS];
                start.wait();
                for connection in 0..CONNECTIONS {
                    // Half of the listeners use the hand-off that takes a worker directly.
                    let worker = if listener % 2 == 0 {
                        let Poll::Ready(Ok(((), worker))) =
                            pool.poll_next_worker(|_, _| Poll::Ready(Ok(())))
                        else {
                            panic!("connection {connection} was not accepted");
                        };
                        worker
                    } else {
                        pool.next_worker()
                    };
                    taken[worker] += 1;
                }

                taken
            })
        })
        .collect();

    let mut taken = [0usize; WORKERS];
    for listener in listeners {
        let counts = listener.join().expect("listener thread panicked");
        for (total, count) in taken.iter_mut().zip(counts) {
            *total += count;
        }
    }

    assert_eq!(taken, [LISTENERS * CONNECTIONS / WORKERS; WORKERS]);
}

#[test]
fn formatting_a_pool_does_not_hold_its_lock_while_it_writes() {
    use std::fmt::Write as _;

    /// A writer that stops in its first write until the test lets it go on.
    struct Paused {
        reached: Option<std_mpsc::Sender<()>>,
        pass: std_mpsc::Receiver<()>,
    }

    impl fmt::Write for Paused {
        fn write_str(&mut self, _text: &str) -> fmt::Result {
            if let Some(reached) = self.reached.take() {
                let _ = reached.send(());
                let _ = self.pass.recv_timeout(TIMEOUT);
            }

            Ok(())
        }
    }

    let pool = WorkerPool::new(1).expect("pool builds");
    let (reached_tx, reached_rx) = std_mpsc::channel();
    let (pass_tx, pass_rx) = std_mpsc::channel();
    let formatted = pool.clone();
    let formatter = thread::spawn(move || {
        let mut out = Paused {
            reached: Some(reached_tx),
            pass: pass_rx,
        };
        write!(out, "{formatted:?}").expect("formatting succeeds");
    });
    reached_rx
        .recv_timeout(TIMEOUT)
        .expect("the pool was never written");

    // The writer is the caller's code. It may be about to lock something that another thread
    // holds while that thread takes a lease, as a starting server does.
    let leased = pool.clone();
    let (lease_tx, lease_rx) = std_mpsc::channel();
    let leaser = thread::spawn(move || {
        let _ = lease_tx.send(leased.lease().is_ok());
    });
    let lease = lease_rx.recv_timeout(Duration::from_secs(1));
    pass_tx.send(()).expect("the writer left early");
    formatter.join().expect("the formatting thread panicked");
    leaser.join().expect("the leasing thread panicked");

    assert_eq!(
        lease,
        Ok(true),
        "the pool was locked while its `Debug` output was being written"
    );
}
