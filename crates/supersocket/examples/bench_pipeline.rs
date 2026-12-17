//! Benchmark of custom session state, middleware, command dispatch and command filters.
//!
//! Run with `cargo run --release --example bench_pipeline`; `tools/bench/README.md` has the
//! load generator and how to measure. The listener is loopback-only. Commands use CRLF: NAME,
//! WHOAMI, ECHO, STATS, RELAY, BROADCAST and QUIT. No per-request logging is enabled.
//!
//! Environment variables:
//!
//! - `BENCH_STALL=1`: trace NAME mappings, echo progress, broadcast traversal and Linux scheduling
//!   to stderr. Heartbeats cover the multi-thread runtime or the dedicated accept loop and
//!   each dedicated worker on its first valid NAME.
//! - `BENCH_PORT`: the port, default 4040.
//! - `BENCH_THREADS`: the number of Tokio worker threads, default 8.
//! - `BENCH_MAX_SESSIONS`: how many sessions the connection middleware admits at a time,
//!   default 20000.
//! - `BENCH_RUNTIME`: `multithread`, the default, serves every connection from one server on a
//!   multi-thread runtime. `percore` starts `BENCH_THREADS` threads, each with a current-thread
//!   runtime and a server of its own, all listening on the port with `SO_REUSEPORT` (Unix except
//!   Solaris, illumos, Cygwin and NuttX); Linux spreads new connections among them. A connection
//!   stays on the thread that accepted it and each server only sees its own sessions (so `RELAY`
//!   and `BROADCAST` only reach sessions on the same server), while the session limit counts them
//!   all. If one server fails, all of them stop. `dedicated` builds one `WorkerPool` with
//!   `BENCH_THREADS` dedicated `current_thread` worker threads and one server started from a small
//!   `current_thread` runtime that only accepts and coordinates; accepted connections are assigned
//!   round-robin across the workers and share one `SessionContainer`, so `RELAY` and `BROADCAST`
//!   reach every session, unlike `percore`.
//! - `BENCH_HANDOFF`: `enter` (the default) or `reregister`; applies to `BENCH_RUNTIME=dedicated`
//!   and selects how accepted sockets reach a worker (`WorkerHandoff::Enter` or
//!   `WorkerHandoff::Reregister`).
//!
//! Tokio runtime settings for experiments, unset by default (see `tokio::runtime::Builder`):
//!
//! - `RT_EVENT_INTERVAL`: how many tasks a worker runs between polls for I/O and timers
//!   (`event_interval`, 61 by default). In `dedicated` mode, applies to the workers' runtimes.
//! - `RT_GLOBAL_QUEUE_INTERVAL`: how many tasks a worker runs between checks of the global
//!   queue (`global_queue_interval`). With 1, it runs its own tasks only while the global queue
//!   is empty, which starves them on a saturated server. In `dedicated` mode, applies to the
//!   workers' runtimes, which use 8 when it is unset.
//! - `RT_MAX_IO_EVENTS`: the most I/O events one poll of the driver takes
//!   (`max_io_events_per_tick`, 1024 by default). Rejected in `dedicated` mode.
//! - `RT_MAX_IO_EVENTS_BUSY`: the same for a worker that still has tasks to run
//!   (`max_io_events_per_busy_tick`, by default the value of `RT_MAX_IO_EVENTS`). Rejected in
//!   `dedicated` mode.
//! - `RT_DISABLE_LIFO=1`: no LIFO slot in the multi-thread runtime (`disable_lifo_slot`).
//!   Rejected in `dedicated` mode.
//! - `RT_METRICS=1`: prints the scheduler's counters every 500 ms, as described in
//!   `tools/bench/README.md`. Rejected in `dedicated` mode.
//!
//! `RT_DISABLE_LIFO` and `RT_METRICS` need a build with `RUSTFLAGS="--cfg tokio_unstable"`.

#[path = "../../../tools/bench/src/stall.rs"]
mod stall;

use std::{
    env, io,
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use supersocket::{
    BoxError, ListenOptions, ServerBuilder, WorkerHandoff, WorkerPool, prelude::*, shutdown_signal,
};
use tokio::{
    runtime::{Builder, Runtime},
    sync::watch,
};

#[derive(Default)]
struct UserState {
    name: Mutex<Option<String>>,
    echo_count: AtomicUsize,
}

impl UserState {
    fn name(&self) -> String {
        self.name
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| "anonymous".into())
    }

    fn is_named(&self) -> bool {
        self.name.lock().unwrap().is_some()
    }

    fn set_name(&self, name: String) {
        *self.name.lock().unwrap() = Some(name);
    }
}

type UserSession = Session<UserState>;

impl SessionState for UserState {
    async fn on_connected(session: &Session<Self>) {
        if session.send("READY\r\n").await.is_err() {
            session.close(CloseReason::SocketError);
        }
    }
}

/// Admits at most `limit` sessions at a time. Clones share the count, so the servers of the
/// `percore` mode admit `limit` sessions together.
#[derive(Clone)]
struct ConnectionLimit {
    limit: usize,
    active: Arc<AtomicUsize>,
}

impl ConnectionLimit {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            active: Arc::default(),
        }
    }
}

impl Middleware<UserState> for ConnectionLimit {
    async fn register_session(&self, session: &UserSession) -> bool {
        #[allow(deprecated, reason = "Rust 1.85 lacks AtomicUsize::try_update")]
        let admitted = self
            .active
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |active| {
                (active < self.limit).then(|| active + 1)
            })
            .is_ok();
        if !admitted && session.send("ERR server busy\r\n").await.is_err() {
            session.close(CloseReason::SocketError);
        }
        admitted
    }

    async fn unregister_session(&self, _session: &UserSession) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

fn is_valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 32
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn is_valid_payload(payload: &str) -> bool {
    !payload.trim().is_empty() && !payload.chars().any(char::is_control)
}

struct Name<const TRACE: bool>;

impl<const TRACE: bool> AsyncCommand<CommandPackage, UserState> for Name<TRACE> {
    fn key(&self) -> String {
        "NAME".into()
    }

    async fn execute(&self, session: &UserSession, package: CommandPackage) -> HandlerResult {
        let name = package.body.trim();
        if !is_valid_name(name) {
            session.send("ERR invalid name\r\n").await?;
            return Ok(());
        }

        if TRACE {
            thread_local! {
                static STARTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
            }

            let thread = thread::current();
            let worker = thread.name().unwrap_or("?");
            if worker.starts_with("ss-") && !STARTED.replace(true) {
                stall::heartbeat(worker.to_owned());
            }

            if let Some(index) = name
                .strip_prefix("w_")
                .and_then(|v| v.parse::<usize>().ok())
            {
                eprintln!("STALL map {index} {worker}");
            }
        }

        session.set_name(name.to_owned());
        let _ = session.bind_key(name);
        session.send(format!("OK name={name}\r\n")).await?;
        Ok(())
    }
}

struct WhoAmI;

impl AsyncCommand<CommandPackage, UserState> for WhoAmI {
    fn key(&self) -> String {
        "WHOAMI".into()
    }

    async fn execute(&self, session: &UserSession, package: CommandPackage) -> HandlerResult {
        if !package.body.trim().is_empty() {
            session.send("ERR usage: WHOAMI\r\n").await?;
            return Ok(());
        }
        session
            .send(format!("OK name={}\r\n", session.name()))
            .await?;
        Ok(())
    }
}

struct Echo<const TRACE: bool>;

impl<const TRACE: bool> AsyncCommand<CommandPackage, UserState> for Echo<TRACE> {
    fn key(&self) -> String {
        "ECHO".into()
    }

    async fn execute(&self, session: &UserSession, package: CommandPackage) -> HandlerResult {
        if TRACE {
            stall::progress(std::time::Instant::now());
        }

        session
            .send_vectored(&[b"OK echo=", package.body.as_bytes(), b"\r\n"])
            .await?;
        Ok(())
    }
}

/// Rejected messages never execute the command or its after-filter, so only successful, valid
/// ECHO commands increment the count. The C# benchmark uses the same before/after filter logic.
struct RequireName;

impl CommandFilter<CommandPackage, UserState> for RequireName {
    async fn on_executing(&self, session: &UserSession, package: &CommandPackage) -> bool {
        let rejection = if !session.is_named() {
            "ERR set NAME first\r\n"
        } else if package.body.trim().is_empty() || package.body.chars().any(char::is_control) {
            "ERR invalid echo\r\n"
        } else {
            return true;
        };
        if session.send(rejection).await.is_err() {
            session.close(CloseReason::SocketError);
        }
        false
    }

    async fn on_executed(&self, session: &UserSession, _key: &String, result: &HandlerResult) {
        if result.is_ok() {
            session.echo_count.fetch_add(1, Ordering::SeqCst);
        }
    }
}

struct Stats;

impl AsyncCommand<CommandPackage, UserState> for Stats {
    fn key(&self) -> String {
        "STATS".into()
    }

    async fn execute(&self, session: &UserSession, package: CommandPackage) -> HandlerResult {
        if !package.body.trim().is_empty() {
            session.send("ERR usage: STATS\r\n").await?;
            return Ok(());
        }
        let count = session.echo_count.load(Ordering::SeqCst);
        session.send(format!("OK count={count}\r\n")).await?;
        Ok(())
    }
}

struct Relay;

impl AsyncCommand<CommandPackage, UserState> for Relay {
    fn key(&self) -> String {
        "RELAY".into()
    }

    async fn execute(&self, session: &UserSession, package: CommandPackage) -> HandlerResult {
        let Some((target_name, payload)) = package.body.split_once(' ') else {
            session
                .send("ERR usage: RELAY <target> <payload>\r\n")
                .await?;
            return Ok(());
        };
        if !is_valid_name(target_name) || !is_valid_payload(payload) {
            session
                .send("ERR usage: RELAY <target> <payload>\r\n")
                .await?;
            return Ok(());
        }

        let Some(target) = session.server().sessions().get_by_key(target_name) else {
            session.send("ERR not found\r\n").await?;
            return Ok(());
        };

        let reply = match target.try_send_vectored(&[b"RELAY ", payload.as_bytes(), b"\r\n"]) {
            Ok(()) => "OK relay\r\n",
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => "ERR busy\r\n",
            Err(_) => "ERR not found\r\n",
        };
        session.send(reply).await?;
        Ok(())
    }
}

struct Broadcast<const TRACE: bool>;

impl<const TRACE: bool> AsyncCommand<CommandPackage, UserState> for Broadcast<TRACE> {
    fn key(&self) -> String {
        "BROADCAST".into()
    }

    async fn execute(&self, session: &UserSession, package: CommandPackage) -> HandlerResult {
        let Some((mode, payload)) = package.body.split_once(' ') else {
            session
                .send("ERR usage: BROADCAST <locked|snapshot> <payload>\r\n")
                .await?;
            return Ok(());
        };
        if !matches!(mode, "locked" | "snapshot") || !is_valid_payload(payload) {
            session
                .send("ERR usage: BROADCAST <locked|snapshot> <payload>\r\n")
                .await?;
            return Ok(());
        }

        let mut message = Vec::with_capacity(12 + payload.len());
        message.extend_from_slice(b"BROADCAST ");
        message.extend_from_slice(payload.as_bytes());
        message.extend_from_slice(b"\r\n");

        let mut reached = 0usize;
        let mut refused = 0usize;
        let start = TRACE.then(std::time::Instant::now);
        if mode == "locked" {
            session.server().sessions().for_each(|target| {
                if target.try_send(&message).is_ok() {
                    reached += 1;
                } else {
                    refused += 1;
                }
            });
        } else {
            let targets = session.server().sessions().all();
            for target in &targets {
                if target.try_send(&message).is_ok() {
                    reached += 1;
                } else {
                    refused += 1;
                }
            }
        }

        if let Some(start) = start {
            let elapsed = start.elapsed().as_micros();
            let worker = thread::current();
            eprintln!(
                "STALL send {} {} {elapsed} {}",
                stall::now(),
                worker.name().unwrap_or("?"),
                stall::thread_id()
            );
        }

        session
            .send(format!(
                "OK broadcast reached={reached} refused={refused}\r\n"
            ))
            .await?;
        Ok(())
    }
}

struct Quit;

impl AsyncCommand<CommandPackage, UserState> for Quit {
    fn key(&self) -> String {
        "QUIT".into()
    }

    async fn execute(&self, session: &UserSession, package: CommandPackage) -> HandlerResult {
        if !package.body.trim().is_empty() {
            session.send("ERR usage: QUIT\r\n").await?;
            return Ok(());
        }
        session.send("BYE\r\n").await?;
        session.close(CloseReason::LocalClosed);
        Ok(())
    }
}

/// The number in the variable `name`, from 1 to `maximum`, or `default` if it is not set.
fn env_number(name: &str, default: usize, maximum: usize) -> Result<usize, BoxError> {
    let number = env_positive(name)?.unwrap_or(default);
    if number > maximum {
        return Err(format!("{name} must be in 1..={maximum}").into());
    }

    Ok(number)
}

/// The positive integer in the variable `name`, or `None` if it is not set.
fn env_positive<T: FromStr + PartialEq + From<u8>>(name: &str) -> Result<Option<T>, BoxError> {
    let value = match env::var(name) {
        Ok(value) => value,
        Err(env::VarError::NotPresent) => return Ok(None),
        Err(error) => return Err(format!("{name}: {error}").into()),
    };
    match value.parse::<T>() {
        Ok(number) if number != T::from(0) => Ok(Some(number)),
        _ => Err(format!("{name} must be a positive integer").into()),
    }
}

/// Whether the variable `name` is set to `1`.
fn env_flag(name: &str) -> bool {
    env::var(name).is_ok_and(|value| value == "1")
}

/// The socket hand-off strategy in `BENCH_HANDOFF` (`enter` by default, or `reregister`).
fn env_handoff() -> Result<WorkerHandoff, BoxError> {
    match env::var("BENCH_HANDOFF") {
        Err(env::VarError::NotPresent) => Ok(WorkerHandoff::Enter),
        Err(error) => Err(format!("BENCH_HANDOFF: {error}").into()),
        Ok(value) => match value.as_str() {
            "enter" => Ok(WorkerHandoff::Enter),
            "reregister" => Ok(WorkerHandoff::Reregister),
            _ => Err("BENCH_HANDOFF must be enter or reregister".into()),
        },
    }
}

/// Configures the benchmark server builder. `reuse_port` lets the servers of the `percore` mode
/// share the port.
fn server_builder(
    port: usize,
    limit: ConnectionLimit,
    reuse_port: bool,
) -> ServerBuilder<CommandPackage, UserState> {
    Server::builder(CommandLineFilter::default)
        .session::<UserState>()
        .middleware(limit)
        .commands(|commands| {
            if stall::enabled() {
                commands
                    .add(Name::<true>)
                    .add(Echo::<true>.with_filter(RequireName))
                    .add(Broadcast::<true>);
            } else {
                commands
                    .add(Name::<false>)
                    .add(Echo::<false>.with_filter(RequireName))
                    .add(Broadcast::<false>);
            }

            commands.add(WhoAmI).add(Stats).add(Relay).add(Quit);
            commands.on_unknown(async |session, _package| {
                session.send("ERR unknown command\r\n").await?;
                Ok(())
            });
        })
        .on_error(async |_session, _error| ErrorAction::Close)
        .configure(|options| {
            options.name = "bench-pipeline".into();
            options.max_package_length = 4096;
            options.package_handling_timeout = Duration::from_secs(30);
            options.send_timeout = Some(Duration::from_secs(5));
            options.close_timeout = Duration::from_secs(2);
            options.listeners.push(ListenOptions {
                backlog: 1024,
                no_delay: true,
                reuse_port,
                socket_receive_buffer_size: Some(4096),
                socket_send_buffer_size: Some(4096),
                ..ListenOptions::new(format!("127.0.0.1:{port}"))
            });
        })
}

/// The benchmark server. `reuse_port` lets the servers of the `percore` mode share the port.
fn build_server(
    port: usize,
    limit: ConnectionLimit,
    reuse_port: bool,
) -> Result<Server<CommandPackage, UserState>, BoxError> {
    Ok(server_builder(port, limit, reuse_port).build()?)
}

/// Tokio runtime settings from the `RT_*` variables. Unset ones keep Tokio's defaults.
struct Tuning {
    event_interval: Option<u32>,
    global_queue_interval: Option<u32>,
    max_io_events: Option<usize>,
    max_io_events_busy: Option<usize>,
    disable_lifo: bool,
    metrics: bool,
}

impl Tuning {
    fn from_env() -> Result<Self, BoxError> {
        Ok(Self {
            event_interval: env_positive("RT_EVENT_INTERVAL")?,
            global_queue_interval: env_positive("RT_GLOBAL_QUEUE_INTERVAL")?,
            max_io_events: env_positive("RT_MAX_IO_EVENTS")?,
            max_io_events_busy: env_positive("RT_MAX_IO_EVENTS_BUSY")?,
            disable_lifo: env_flag("RT_DISABLE_LIFO"),
            metrics: env_flag("RT_METRICS"),
        })
    }

    fn require_unstable(&self) -> Result<(), BoxError> {
        if cfg!(not(tokio_unstable)) && (self.disable_lifo || self.metrics) {
            return Err("RT_DISABLE_LIFO and RT_METRICS need --cfg tokio_unstable".into());
        }

        Ok(())
    }

    /// Builds a runtime with I/O, timers and these settings.
    fn build(&self, builder: &mut Builder) -> io::Result<Runtime> {
        builder.enable_all();
        if let Some(interval) = self.event_interval {
            builder.event_interval(interval);
        }

        if let Some(interval) = self.global_queue_interval {
            builder.global_queue_interval(interval);
        }

        if let Some(events) = self.max_io_events {
            builder.max_io_events_per_tick(events);
        }

        if let Some(events) = self.max_io_events_busy {
            builder.max_io_events_per_busy_tick(events);
        }

        #[cfg(tokio_unstable)]
        if self.disable_lifo {
            builder.disable_lifo_slot();
        }

        builder.build()
    }
}

/// Prints a `METRICS` line with the scheduler counters of `runtimes`, all runtimes and workers
/// summed, every 500 ms on a thread of its own.
#[cfg(tokio_unstable)]
fn print_metrics(runtimes: Vec<tokio::runtime::Handle>) {
    use std::time::{SystemTime, UNIX_EPOCH};

    let metrics: Vec<_> = runtimes.iter().map(|runtime| runtime.metrics()).collect();
    thread::spawn(move || {
        loop {
            thread::sleep(Duration::from_millis(500));
            let time = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs_f64();
            let mut global = 0;
            let mut local = 0;
            let mut overflow = 0;
            let mut steal = 0;
            let mut polls = 0;
            let mut busy = Duration::ZERO;
            let mut io_ready = 0;
            let mut remote = 0;
            for runtime in &metrics {
                global += runtime.global_queue_depth();
                io_ready += runtime.io_driver_ready_count();
                remote += runtime.remote_schedule_count();
                for worker in 0..runtime.num_workers() {
                    local += runtime.worker_local_queue_depth(worker);
                    overflow += runtime.worker_overflow_count(worker);
                    steal += runtime.worker_steal_count(worker);
                    polls += runtime.worker_poll_count(worker);
                    busy += runtime.worker_total_busy_duration(worker);
                }
            }

            let busy = busy.as_secs_f64();
            println!(
                "METRICS {{\"t\":{time:.3},\"global\":{global},\"local\":{local},\"overflow\":{overflow},\"steal\":{steal},\"polls\":{polls},\"busy\":{busy:.3},\"io_ready\":{io_ready},\"remote\":{remote}}}"
            );
        }
    });
}

/// Runs one server on a multi-thread runtime until Ctrl+C or SIGTERM.
fn run_multi_thread(
    port: usize,
    threads: usize,
    limit: ConnectionLimit,
    tuning: &Tuning,
) -> Result<(), BoxError> {
    let server = build_server(port, limit, false)?;
    let runtime = tuning.build(Builder::new_multi_thread().worker_threads(threads))?;
    #[cfg(tokio_unstable)]
    if tuning.metrics {
        print_metrics(vec![runtime.handle().clone()]);
    }

    if stall::enabled() {
        runtime.block_on(async { stall::heartbeat("multi".into()) });
    }

    runtime.block_on(server.run())?;
    Ok(())
}

/// Sets the stop signal of the `percore` servers when dropped, so a server thread that ends,
/// whether it returns or panics, stops the others.
struct StopOnDrop(watch::Sender<bool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

/// Runs a current-thread runtime with a server of its own on each of `threads` threads, all
/// listening on `port` with `SO_REUSEPORT`, until Ctrl+C or SIGTERM or until a server fails.
fn run_per_core(
    port: usize,
    threads: usize,
    limit: ConnectionLimit,
    tuning: &Tuning,
) -> Result<(), BoxError> {
    let mut servers = Vec::with_capacity(threads);
    for _ in 0..threads {
        let runtime = tuning.build(&mut Builder::new_current_thread())?;
        servers.push((runtime, build_server(port, limit.clone(), true)?));
    }

    #[cfg(tokio_unstable)]
    if tuning.metrics {
        print_metrics(
            servers
                .iter()
                .map(|(runtime, _)| runtime.handle().clone())
                .collect(),
        );
    }

    // Setting `stop` stops every server. A server thread that ends on its own, such as one that
    // cannot bind the port or one that panics, sets it as well.
    let stop = watch::Sender::new(false);
    let mut workers = Vec::with_capacity(threads);
    for (index, (runtime, server)) in servers.into_iter().enumerate() {
        let mut stopping = stop.subscribe();
        let guard = StopOnDrop(stop.clone());
        let worker = thread::Builder::new()
            .name(format!("server-{index}"))
            .spawn(move || {
                let _guard = guard;
                runtime.block_on(server.run_until(async move {
                    let _ = stopping.wait_for(|stopped| *stopped).await;
                }))
            })?;
        workers.push(worker);
    }

    let mut stopping = stop.subscribe();
    let signal = Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            tokio::select! {
                result = shutdown_signal() => result,
                _ = stopping.wait_for(|stopped| *stopped) => Ok(()),
            }
        });
    stop.send_replace(true);
    for worker in workers {
        worker.join().map_err(|_| "a server thread panicked")??;
    }

    signal?;
    Ok(())
}

/// Runs one server backed by a `WorkerPool` of `threads` dedicated `current_thread` workers,
/// started from a small `current_thread` runtime that only accepts and coordinates, until Ctrl+C,
/// SIGTERM, or a worker thread failure.
fn run_dedicated(
    port: usize,
    threads: usize,
    limit: ConnectionLimit,
    tuning: &Tuning,
) -> Result<(), BoxError> {
    let mut unsupported = Vec::new();
    if tuning.max_io_events.is_some() {
        unsupported.push("RT_MAX_IO_EVENTS");
    }

    if tuning.max_io_events_busy.is_some() {
        unsupported.push("RT_MAX_IO_EVENTS_BUSY");
    }

    if tuning.disable_lifo {
        unsupported.push("RT_DISABLE_LIFO");
    }

    if tuning.metrics {
        unsupported.push("RT_METRICS");
    }

    if !unsupported.is_empty() {
        return Err(format!(
            "{} cannot be applied in BENCH_RUNTIME=dedicated mode",
            unsupported.join(", ")
        )
        .into());
    }

    let handoff = env_handoff()?;

    let runtime = Builder::new_current_thread().enable_all().build()?;

    let mut pool_builder = WorkerPool::builder().workers(threads);
    if let Some(interval) = tuning.global_queue_interval {
        pool_builder = pool_builder.global_queue_interval(interval);
    }

    if let Some(interval) = tuning.event_interval {
        pool_builder = pool_builder.event_interval(interval);
    }

    if stall::enabled() {
        pool_builder = pool_builder.thread_name("ss");
        runtime.block_on(async { stall::heartbeat("accept".into()) });
    }

    let pool = pool_builder.build()?;
    let server = match server_builder(port, limit, false)
        .worker_pool(pool.clone())
        .worker_handoff(handoff)
        .build()
    {
        Ok(server) => server,
        Err(error) => {
            let _ = runtime.block_on(pool.shutdown());
            return Err(error.into());
        }
    };

    runtime.block_on(async move {
        let run_result = match server.start() {
            Ok(_) => {
                let signal = tokio::select! {
                    result = shutdown_signal() => result.map_err(BoxError::from),
                    () = pool.failed() => Err("a worker pool thread exited unexpectedly".into()),
                };

                server.shutdown().await;
                signal
            }
            Err(error) => Err(error.into()),
        };

        drop(server);

        let pool_result = pool.shutdown().await;
        run_result?;
        pool_result?;
        Ok(())
    })
}

fn main() -> Result<(), BoxError> {
    if stall::enabled() {
        stall::observe();
    }

    let port = env_number("BENCH_PORT", 4040, 65535)?;
    let threads = env_number("BENCH_THREADS", 8, 1024)?;
    let limit = ConnectionLimit::new(env_number("BENCH_MAX_SESSIONS", 20000, 1_000_000)?);
    let tuning = Tuning::from_env()?;
    match env::var("BENCH_RUNTIME").as_deref() {
        Err(env::VarError::NotPresent) | Ok("multithread") => {
            tuning.require_unstable()?;
            run_multi_thread(port, threads, limit, &tuning)
        }
        Ok("percore") => {
            tuning.require_unstable()?;
            run_per_core(port, threads, limit, &tuning)
        }
        Ok("dedicated") => run_dedicated(port, threads, limit, &tuning),
        _ => Err("BENCH_RUNTIME must be multithread, percore or dedicated".into()),
    }
}
