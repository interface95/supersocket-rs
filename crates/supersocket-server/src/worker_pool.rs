#[cfg(test)]
use std::collections::HashMap;
use std::{
    cell::Cell,
    fmt,
    future::Future,
    io,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    task::Poll,
    thread,
};

use tokio::runtime::{Builder as TokioRuntimeBuilder, Handle, Runtime};
use tokio_util::sync::CancellationToken;

const DEFAULT_THREAD_NAME: &str = "supersocket-worker";

/// How many tasks a worker with work of its own runs between checks of its global queue, unless
/// [`WorkerPoolBuilder::global_queue_interval`] sets another value.
///
/// A task woken from another thread lands in the global queue: a session woken by a send or
/// broadcast from another worker, or a connection handed over by the accept loop. With Tokio's
/// default of 31, a broadcast from one worker left a few hundred sessions on each of the others
/// in that queue, and some waited 40–80 ms while their worker kept serving its own connections.
/// At 8 the queue empties about four times faster, and the throughput stayed the same.
const DEFAULT_GLOBAL_QUEUE_INTERVAL: u32 = 8;

static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static CURRENT_WORKER: Cell<Option<(u64, usize)>> = const { Cell::new(None) };
}

/// A shareable pool of dedicated worker threads, each driving its own single-threaded Tokio
/// runtime.
///
/// Each worker thread builds a `current_thread` Tokio runtime with I/O and timer drivers enabled.
/// Cloning a `WorkerPool` is cheap and shares the underlying pool, so several servers (for
/// example across configuration hot-reload generations) can use the same pool.
///
/// # Execution model
///
/// - **No task migration:** tasks spawned onto a worker stay pinned to that worker thread for
///   their entire lifetime and never move to another worker.
/// - **Blocking work stalls the worker:** because each worker runs a `current_thread` runtime,
///   blocking I/O, CPU-heavy loops or synchronous locks stall every other connection task on that
///   worker. Move blocking work off the worker thread (for example with
///   [`tokio::task::spawn_blocking`]).
/// - **`tokio::task::block_in_place` panics:** `current_thread` runtimes do not support
///   `tokio::task::block_in_place`; calling it from a worker task will panic.
/// - **Extra OS threads:** the pool spawns its own dedicated OS threads in addition to whatever
///   threads the caller's own Tokio runtime already runs.
/// - **Tasks started by handlers stay on the worker:** `tokio::spawn` inside a handler starts the
///   task on that worker's runtime, and the task is dropped when the workers stop.
/// - **Work from other threads waits its turn:** a task woken from outside a worker (a session
///   that a handler on another worker sends to, or a connection handed over by the accept loop)
///   waits in the worker's global queue. A worker with work of its own checks that queue every 8
///   tasks, more often than the 31 that Tokio uses for a `current_thread` runtime.
///
/// # Lifetime and shutdown
///
/// Worker threads keep running until both of the following hold: the pool has been closed with
/// [`close`](Self::close) (or [`shutdown`](Self::shutdown)) or every `WorkerPool` handle has been
/// dropped, **and** no active keep-alive lease (for example from a live server or detached
/// transport) remains. When a worker exits, it shuts down and drops its own runtime on its own
/// thread.
///
/// If a worker thread terminates unexpectedly, [`is_failed`](Self::is_failed) becomes `true` and
/// [`failed`](Self::failed) completes while the remaining workers stay running until the normal
/// exit condition is met.
#[derive(Clone)]
pub struct WorkerPool {
    inner: Arc<Inner>,
}

impl WorkerPool {
    /// Create a worker pool with `workers` dedicated worker threads and default settings.
    ///
    /// Startup is synchronous: every worker thread is spawned and builds its Tokio runtime before
    /// this function returns. If any worker fails to start, workers already started are stopped
    /// and joined before the error is returned.
    pub fn new(workers: usize) -> Result<Self, WorkerPoolError> {
        Self::builder().workers(workers).build()
    }

    /// Return a [`WorkerPoolBuilder`] for customizing worker count and thread naming.
    pub fn builder() -> WorkerPoolBuilder {
        WorkerPoolBuilder::new()
    }

    /// Number of worker threads configured in this pool.
    pub fn workers(&self) -> usize {
        self.inner.handles.len()
    }

    /// Stop accepting new tasks on this pool.
    ///
    /// Calling `close` is idempotent and safe from any thread, including one of this pool's own
    /// workers. Once closed, no new tasks are accepted. If no keep-alive leases are outstanding,
    /// worker threads are signaled to exit immediately; otherwise they exit once the last lease
    /// is released.
    pub fn close(&self) {
        self.inner.shared.close();
    }

    /// Close the pool and wait until every worker thread has exited.
    ///
    /// Multiple callers may await `shutdown` concurrently and all will complete once every worker
    /// has exited. Dropping a `shutdown` future leaves the pool closing and does not disturb other
    /// waiters.
    ///
    /// If any keep-alive lease is still outstanding (for example a detached connection or a server
    /// still using the pool), `shutdown` keeps waiting until every lease has been released.
    ///
    /// Returns [`WorkerPoolError::CalledFromWorker`] immediately without closing the pool if
    /// called from one of this pool's own worker threads.
    pub async fn shutdown(&self) -> Result<(), WorkerPoolError> {
        if self.current_worker().is_some() {
            return Err(WorkerPoolError::CalledFromWorker);
        }

        self.close();
        self.inner.shared.all_exited.cancelled().await;
        Ok(())
    }

    /// Returns `true` if any worker thread has exited unexpectedly.
    ///
    /// Once a worker fails, this stays `true` for the rest of the pool's lifetime. A panic inside
    /// a spawned task is caught by Tokio and does not mark the pool failed.
    pub fn is_failed(&self) -> bool {
        self.inner.shared.failed_flag.load(Ordering::Acquire)
    }

    /// Resolves once any worker thread has exited unexpectedly, and stays resolved for future
    /// callers.
    ///
    /// A panic inside a spawned task does not trigger this notification.
    pub async fn failed(&self) {
        self.inner.shared.failed.cancelled().await;
    }

    /// Takes the next worker in round-robin order.
    pub(crate) fn next_worker(&self) -> usize {
        let mut next = self.lock_next_worker();
        let worker = *next;
        *next = (worker + 1) % self.inner.handles.len();
        worker
    }

    /// Offers the next worker in round-robin order to `poll` and takes it only if `poll`
    /// accepted a connection.
    ///
    /// A socket accepted inside a worker's runtime context belongs to that worker from then
    /// on, so the choice and the accept must be one step: `poll` runs under the lock that
    /// orders the workers. Listeners polled at the same time therefore never give two
    /// connections the same turn. `poll` must not block: it is one non-blocking accept.
    pub(crate) fn poll_next_worker<T>(
        &self,
        poll: impl FnOnce(usize, &Handle) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<(T, usize)>> {
        let mut next = self.lock_next_worker();
        let worker = *next;
        match poll(worker, &self.inner.handles[worker]) {
            Poll::Ready(Ok(value)) => {
                *next = (worker + 1) % self.inner.handles.len();
                Poll::Ready(Ok((value, worker)))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending => Poll::Pending,
        }
    }

    fn lock_next_worker(&self) -> MutexGuard<'_, usize> {
        // The guarded index is always a valid worker, even if `poll` panicked under the lock.
        self.inner
            .next_worker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(crate) fn handle(&self, worker: usize) -> &Handle {
        &self.inner.handles[worker]
    }

    #[cfg(test)]
    pub(crate) fn lease_count(&self) -> usize {
        self.inner
            .shared
            .lifecycle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .leases
    }

    pub(crate) fn failed_token(&self) -> CancellationToken {
        self.inner.shared.failed.clone()
    }

    pub(crate) fn spawn_on<F>(&self, worker: usize, task: F) -> Result<(), WorkerPoolError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let handle = &self.inner.handles[worker];

        // Drop `task` only after releasing `lifecycle` so a task holding a `WorkerPool` or `Lease`
        // cannot re-enter the mutex on rejection or on a closed runtime handle.
        if let Err(err) = self.check_usable() {
            drop(task);
            return Err(err);
        }

        handle.spawn(task);
        Ok(())
    }

    pub(crate) fn lease(&self) -> Result<Lease, WorkerPoolError> {
        Lease::try_acquire(Arc::clone(&self.inner.shared))
    }

    /// A lease for code that runs on one of this pool's workers: `None` on any other thread,
    /// and once the workers have been told to stop.
    ///
    /// Unlike [`lease`](Self::lease) this also works on a closed or failed pool. Workers that
    /// have not been told to stop keep running for as long as a lease remains, and the caller
    /// is on one of them.
    pub(crate) fn lease_on_worker(&self) -> Option<Lease> {
        self.current_worker()?;
        Lease::acquire_unless_stopping(Arc::clone(&self.inner.shared))
    }

    /// Whether [`spawn_on`](Self::spawn_on) would accept a task right now.
    pub(crate) fn check_usable(&self) -> Result<(), WorkerPoolError> {
        let state = self
            .inner
            .shared
            .lifecycle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            return Err(WorkerPoolError::Closed);
        }

        if state.failed {
            return Err(WorkerPoolError::Failed);
        }

        Ok(())
    }

    pub(crate) fn current_worker(&self) -> Option<usize> {
        CURRENT_WORKER
            .try_with(|cell| {
                let (pool_id, worker) = cell.get()?;
                (pool_id == self.inner.shared.id).then_some(worker)
            })
            .ok()
            .flatten()
    }
}

impl fmt::Debug for WorkerPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Copy the state out and write it without the lock. The writer is the caller's code,
        // and a server takes this lock while it holds its own lifecycle lock: a writer that
        // asks such a server for its status would wait for a start that waits for this lock.
        let (closed, failed, alive_workers, leases) = {
            let state = self
                .inner
                .shared
                .lifecycle
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            (
                state.closed,
                state.failed,
                state.alive_workers,
                state.leases,
            )
        };

        f.debug_struct("WorkerPool")
            .field("workers", &self.inner.handles.len())
            .field("closed", &closed)
            .field("failed", &failed)
            .field("alive_workers", &alive_workers)
            .field("leases", &leases)
            .finish()
    }
}

/// Builder for a [`WorkerPool`].
#[derive(Debug, Clone)]
pub struct WorkerPoolBuilder {
    workers: Option<usize>,
    thread_name: String,
    global_queue_interval: Option<u32>,
    event_interval: Option<u32>,
}

impl Default for WorkerPoolBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkerPoolBuilder {
    fn new() -> Self {
        Self {
            workers: None,
            thread_name: DEFAULT_THREAD_NAME.to_owned(),
            global_queue_interval: None,
            event_interval: None,
        }
    }

    /// Set the number of dedicated worker threads.
    ///
    /// When omitted, [`build`](Self::build) defaults to [`std::thread::available_parallelism`]
    /// (falling back to `1`). Passing `0` fails [`build`](Self::build) with
    /// [`WorkerPoolError::InvalidWorkerCount`].
    pub fn workers(mut self, workers: usize) -> Self {
        self.workers = Some(workers);
        self
    }

    /// Set the thread name prefix for worker threads.
    ///
    /// Threads are named `<prefix>-<index>` with zero-based indices. The default prefix is
    /// `"supersocket-worker"`.
    pub fn thread_name(mut self, prefix: impl Into<String>) -> Self {
        self.thread_name = prefix.into();
        self
    }

    /// Unstable tuning knob for benchmarks: forwards to
    /// [`tokio::runtime::Builder::global_queue_interval`].
    ///
    /// When unset, workers use 8 rather than Tokio's default of 31 for a `current_thread`
    /// runtime, so that tasks woken from other threads do not wait behind a long run of the
    /// worker's own tasks.
    ///
    /// # Panics
    ///
    /// Panics if `val` is `0`.
    #[doc(hidden)]
    #[track_caller]
    pub fn global_queue_interval(mut self, val: u32) -> Self {
        assert!(val > 0, "global_queue_interval must be greater than 0");
        self.global_queue_interval = Some(val);
        self
    }

    /// Unstable tuning knob for benchmarks: forwards to
    /// [`tokio::runtime::Builder::event_interval`].
    ///
    /// When unset, Tokio's default is preserved.
    ///
    /// # Panics
    ///
    /// Panics if `val` is `0`.
    #[doc(hidden)]
    #[track_caller]
    pub fn event_interval(mut self, val: u32) -> Self {
        assert!(val > 0, "event_interval must be greater than 0");
        self.event_interval = Some(val);
        self
    }

    /// Spawn all worker threads and build each worker's Tokio runtime synchronously.
    ///
    /// If any thread fails to spawn or fails to build its runtime, workers already started are
    /// stopped and joined before the error is returned.
    pub fn build(self) -> Result<WorkerPool, WorkerPoolError> {
        self.build_inner(
            #[cfg(test)]
            Arc::new(TestHooks::default()),
        )
    }

    #[cfg(test)]
    pub(crate) fn build_with_hooks(
        self,
        hooks: Arc<TestHooks>,
    ) -> Result<WorkerPool, WorkerPoolError> {
        self.build_inner(hooks)
    }

    fn build_inner(
        self,
        #[cfg(test)] hooks: Arc<TestHooks>,
    ) -> Result<WorkerPool, WorkerPoolError> {
        let workers = self.workers.unwrap_or_else(default_workers);
        if workers == 0 {
            return Err(WorkerPoolError::InvalidWorkerCount);
        }

        if self.thread_name.contains('\0') {
            return Err(WorkerPoolError::SpawnThread {
                worker: 0,
                source: io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "thread name may not contain interior null bytes",
                ),
            });
        }

        let pool_id = NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed);
        let shared = Arc::new(Shared::new(pool_id));
        let config = RuntimeConfig {
            global_queue_interval: self
                .global_queue_interval
                .unwrap_or(DEFAULT_GLOBAL_QUEUE_INTERVAL),
            event_interval: self.event_interval,
        };
        let mut handles = Vec::with_capacity(workers);
        let mut join_handles = Vec::with_capacity(workers);

        for worker in 0..workers {
            let name = format!("{}-{worker}", self.thread_name);
            let (ready_tx, ready_rx) = mpsc::sync_channel(1);
            let worker_shared = Arc::clone(&shared);
            #[cfg(test)]
            let worker_hooks = Arc::clone(&hooks);

            shared.increment_alive_workers();

            let spawn_result = {
                #[cfg(test)]
                {
                    if hooks.fail_thread_spawn_on == Some(worker) {
                        Err(io::Error::other("injected thread spawn failure"))
                    } else {
                        thread::Builder::new().name(name).spawn(move || {
                            worker_main(worker, worker_shared, config, ready_tx, worker_hooks);
                        })
                    }
                }

                #[cfg(not(test))]
                {
                    thread::Builder::new().name(name).spawn(move || {
                        worker_main(worker, worker_shared, config, ready_tx);
                    })
                }
            };

            let join_handle = match spawn_result {
                Ok(handle) => handle,
                Err(source) => {
                    shared.decrement_alive_workers_unspawned();
                    rollback_startup(&shared, join_handles);
                    return Err(WorkerPoolError::SpawnThread { worker, source });
                }
            };

            join_handles.push(join_handle);

            match ready_rx.recv() {
                Ok(Ok(handle)) => handles.push(handle),
                Ok(Err(source)) => {
                    rollback_startup(&shared, join_handles);
                    return Err(WorkerPoolError::BuildRuntime { worker, source });
                }
                Err(_) => {
                    rollback_startup(&shared, join_handles);
                    return Err(WorkerPoolError::BuildRuntime {
                        worker,
                        source: io::Error::other("worker thread panicked during startup"),
                    });
                }
            }
        }

        // Detach the started worker threads now that startup succeeded; shutdown waits on
        // `all_exited` asynchronously and never joins threads from an async context.
        drop(join_handles);

        Ok(WorkerPool {
            inner: Arc::new(Inner {
                shared,
                handles: handles.into_boxed_slice(),
                next_worker: Mutex::new(0),
            }),
        })
    }
}

/// Errors returned when building or using a [`WorkerPool`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WorkerPoolError {
    /// The configured worker count was zero.
    #[error("worker count must be at least 1")]
    InvalidWorkerCount,

    /// Spawning a worker OS thread failed.
    #[error("failed to spawn worker thread {worker}: {source}")]
    SpawnThread {
        /// Zero-based index of the worker whose thread could not be spawned.
        worker: usize,
        /// Underlying OS error.
        source: io::Error,
    },

    /// Building a worker's Tokio runtime failed.
    #[error("failed to build runtime for worker {worker}: {source}")]
    BuildRuntime {
        /// Zero-based index of the worker that failed to initialize.
        worker: usize,
        /// Underlying runtime build error.
        source: io::Error,
    },

    /// The pool has been closed and no longer accepts new tasks.
    #[error("the worker pool is closed")]
    Closed,

    /// At least one worker thread exited unexpectedly.
    #[error("a worker pool thread exited unexpectedly")]
    Failed,

    /// [`WorkerPool::shutdown`] was called from one of the pool's own worker threads.
    #[error("cannot shut down a worker pool from one of its own worker threads")]
    CalledFromWorker,
}

/// Keep-alive token that keeps worker runtimes alive while a server or detached transport still
/// depends on them.
#[derive(Debug)]
pub(crate) struct Lease {
    shared: Arc<Shared>,
}

impl Lease {
    fn try_acquire(shared: Arc<Shared>) -> Result<Self, WorkerPoolError> {
        let mut state = shared
            .lifecycle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if state.closed || state.stop_signaled {
            return Err(WorkerPoolError::Closed);
        }

        if state.failed {
            return Err(WorkerPoolError::Failed);
        }

        state.leases = state
            .leases
            .checked_add(1)
            .expect("worker pool lease count overflow");
        drop(state);

        Ok(Self { shared })
    }

    fn acquire_unless_stopping(shared: Arc<Shared>) -> Option<Self> {
        let mut state = shared
            .lifecycle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if state.stop_signaled {
            return None;
        }

        state.leases = state
            .leases
            .checked_add(1)
            .expect("worker pool lease count overflow");
        drop(state);

        Some(Self { shared })
    }
}

impl Clone for Lease {
    fn clone(&self) -> Self {
        let mut state = self
            .shared
            .lifecycle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        debug_assert!(state.leases > 0);
        state.leases = state
            .leases
            .checked_add(1)
            .expect("worker pool lease count overflow");
        drop(state);

        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.shared.release_lease();
    }
}

/// Owned exclusively by public `WorkerPool` handles.
///
/// Neither worker threads nor `Lease`s hold an `Arc<Inner>`, so dropping the last `WorkerPool`
/// handle reliably runs `Inner::drop` and notifies `Shared`.
struct Inner {
    shared: Arc<Shared>,
    handles: Box<[Handle]>,
    next_worker: Mutex<usize>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.shared.on_all_handles_dropped();
    }
}

struct Shared {
    id: u64,
    lifecycle: Mutex<Lifecycle>,
    stop: CancellationToken,
    all_exited: CancellationToken,
    failed_flag: AtomicBool,
    failed: CancellationToken,
}

impl fmt::Debug for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shared").field("id", &self.id).finish()
    }
}

struct Lifecycle {
    leases: usize,
    closed: bool,
    handles_dropped: bool,
    stop_signaled: bool,
    alive_workers: usize,
    failed: bool,
}

impl Shared {
    fn new(id: u64) -> Self {
        Self {
            id,
            lifecycle: Mutex::new(Lifecycle {
                leases: 0,
                closed: false,
                handles_dropped: false,
                stop_signaled: false,
                alive_workers: 0,
                failed: false,
            }),
            stop: CancellationToken::new(),
            all_exited: CancellationToken::new(),
            failed_flag: AtomicBool::new(false),
            failed: CancellationToken::new(),
        }
    }

    fn increment_alive_workers(&self) {
        let mut state = self
            .lifecycle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.alive_workers += 1;
    }

    fn decrement_alive_workers_unspawned(&self) {
        let mut state = self
            .lifecycle
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.alive_workers -= 1;
    }

    fn close(&self) {
        let should_stop = {
            let mut state = self
                .lifecycle
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.closed = true;
            if !state.stop_signaled && state.leases == 0 {
                state.stop_signaled = true;
                true
            } else {
                false
            }
        };

        if should_stop {
            self.stop.cancel();
        }
    }

    fn on_all_handles_dropped(&self) {
        let should_stop = {
            let mut state = self
                .lifecycle
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.handles_dropped = true;
            if !state.stop_signaled && state.leases == 0 {
                state.stop_signaled = true;
                true
            } else {
                false
            }
        };

        if should_stop {
            self.stop.cancel();
        }
    }

    fn release_lease(&self) {
        let should_stop = {
            let mut state = self
                .lifecycle
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.leases -= 1;
            if !state.stop_signaled && state.leases == 0 && (state.closed || state.handles_dropped)
            {
                state.stop_signaled = true;
                true
            } else {
                false
            }
        };

        if should_stop {
            self.stop.cancel();
        }
    }

    fn abort_startup(&self) {
        {
            let mut state = self
                .lifecycle
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.closed = true;
            state.stop_signaled = true;
        }

        self.stop.cancel();
    }
}

#[derive(Clone, Copy)]
struct RuntimeConfig {
    global_queue_interval: u32,
    event_interval: Option<u32>,
}

impl RuntimeConfig {
    fn build(&self) -> io::Result<Runtime> {
        let mut builder = TokioRuntimeBuilder::new_current_thread();
        builder
            .enable_all()
            .global_queue_interval(self.global_queue_interval);

        if let Some(interval) = self.event_interval {
            builder.event_interval(interval);
        }

        builder.build()
    }
}

/// Ensures the worker's Tokio runtime is always torn down with `shutdown_background()` on both
/// normal exit and panic unwind.
///
/// Plain `drop(Runtime)` blocks indefinitely waiting for `tokio::task::spawn_blocking` tasks to
/// finish, which would let a stuck blocking task hang worker exit and `WorkerPool::shutdown()`
/// forever. `shutdown_timeout` avoids an infinite hang only by inventing an arbitrary delay and
/// waits on the blocking pool before `Runtime::drop` cancels and drops async tasks.
/// `shutdown_background()` immediately signals the blocking pool without waiting and then runs
/// `Runtime::drop` synchronously on this worker thread, so every remaining async task is cancelled
/// and dropped on this thread right away while stuck blocking tasks cannot hang worker exit.
struct OwnedRuntime(Option<Runtime>);

impl OwnedRuntime {
    fn new(runtime: Runtime) -> Self {
        Self(Some(runtime))
    }

    fn handle(&self) -> &Handle {
        self.0
            .as_ref()
            .expect("worker runtime is owned until drop")
            .handle()
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.0
            .as_ref()
            .expect("worker runtime is owned until drop")
            .block_on(future)
    }
}

impl Drop for OwnedRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

struct CurrentWorkerGuard;

impl CurrentWorkerGuard {
    fn enter(pool_id: u64, worker: usize) -> Self {
        let _ = CURRENT_WORKER.try_with(|cell| cell.set(Some((pool_id, worker))));
        Self
    }
}

impl Drop for CurrentWorkerGuard {
    fn drop(&mut self) {
        let _ = CURRENT_WORKER.try_with(|cell| cell.set(None));
    }
}

struct WorkerExitGuard {
    shared: Arc<Shared>,
    worker: usize,
    supervise: bool,
    #[cfg(test)]
    hooks: Arc<TestHooks>,
}

impl WorkerExitGuard {
    fn new(shared: Arc<Shared>, worker: usize, #[cfg(test)] hooks: Arc<TestHooks>) -> Self {
        Self {
            shared,
            worker,
            supervise: true,
            #[cfg(test)]
            hooks,
        }
    }

    fn disarm_supervision(&mut self) {
        self.supervise = false;
    }
}

impl Drop for WorkerExitGuard {
    fn drop(&mut self) {
        let (unexpected, became_failed, all_exited) = {
            let mut state = self
                .shared
                .lifecycle
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let unexpected = self.supervise && !state.stop_signaled;
            let became_failed = if unexpected && !state.failed {
                state.failed = true;
                self.shared.failed_flag.store(true, Ordering::Release);
                true
            } else {
                false
            };

            state.alive_workers -= 1;
            let all_exited = state.alive_workers == 0;
            (unexpected, became_failed, all_exited)
        };

        if unexpected {
            tracing::error!(
                worker = self.worker,
                "worker pool thread exited unexpectedly"
            );
        }

        if became_failed {
            self.shared.failed.cancel();
        }

        #[cfg(test)]
        if let Some(tx) = &self.hooks.on_worker_exit {
            let _ = tx.send(self.worker);
        }

        if all_exited {
            self.shared.all_exited.cancel();
        }
    }
}

fn worker_main(
    worker: usize,
    shared: Arc<Shared>,
    config: RuntimeConfig,
    ready_tx: mpsc::SyncSender<io::Result<Handle>>,
    #[cfg(test)] hooks: Arc<TestHooks>,
) {
    // Declared first so it drops last, after the runtime has been torn down and TLS cleared.
    let mut exit_guard = WorkerExitGuard::new(
        Arc::clone(&shared),
        worker,
        #[cfg(test)]
        Arc::clone(&hooks),
    );
    let _current_worker = CurrentWorkerGuard::enter(shared.id, worker);

    let build_result = {
        #[cfg(test)]
        {
            if hooks.fail_runtime_build_on == Some(worker) {
                Err(io::Error::other("injected runtime build failure"))
            } else {
                config.build()
            }
        }

        #[cfg(not(test))]
        {
            config.build()
        }
    };

    let runtime = match build_result {
        Ok(runtime) => OwnedRuntime::new(runtime),
        Err(err) => {
            exit_guard.disarm_supervision();
            let _ = ready_tx.send(Err(err));
            return;
        }
    };

    #[cfg(test)]
    if let Some(tx) = &hooks.on_worker_started {
        let _ = tx.send(worker);
    }

    let handle = runtime.handle().clone();
    if ready_tx.send(Ok(handle)).is_err() {
        exit_guard.disarm_supervision();
        return;
    }

    drop(ready_tx);

    #[cfg(test)]
    let fault = hooks.take_fault(worker);

    runtime.block_on(async {
        #[cfg(test)]
        if let Some(fault) = fault {
            match fault {
                WorkerFault::Panic(trigger) => {
                    tokio::select! {
                        () = shared.stop.cancelled() => {}
                        () = wait_for_trigger(trigger) => panic!("injected worker panic"),
                    }
                }
                WorkerFault::EarlyReturn(trigger) => {
                    tokio::select! {
                        () = shared.stop.cancelled() => {}
                        () = wait_for_trigger(trigger) => {}
                    }
                }
            }

            return;
        }

        shared.stop.cancelled().await;
    });
}

fn rollback_startup(shared: &Shared, join_handles: Vec<thread::JoinHandle<()>>) {
    shared.abort_startup();

    for handle in join_handles {
        let _ = handle.join();
    }
}

fn default_workers() -> usize {
    thread::available_parallelism()
        .map(NonZeroUsize::get)
        .unwrap_or(1)
}

#[cfg(test)]
async fn wait_for_trigger(trigger: tokio::sync::oneshot::Receiver<()>) {
    if trigger.await.is_err() {
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestHooks {
    pub(crate) fail_thread_spawn_on: Option<usize>,
    pub(crate) fail_runtime_build_on: Option<usize>,
    pub(crate) on_worker_started: Option<tokio::sync::mpsc::UnboundedSender<usize>>,
    pub(crate) on_worker_exit: Option<tokio::sync::mpsc::UnboundedSender<usize>>,
    pub(crate) faults: Mutex<HashMap<usize, WorkerFault>>,
}

#[cfg(test)]
impl TestHooks {
    fn take_fault(&self, worker: usize) -> Option<WorkerFault> {
        self.faults
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&worker)
    }
}

#[cfg(test)]
pub(crate) enum WorkerFault {
    Panic(tokio::sync::oneshot::Receiver<()>),
    EarlyReturn(tokio::sync::oneshot::Receiver<()>),
}

#[cfg(test)]
#[path = "worker_pool_tests.rs"]
mod tests;
