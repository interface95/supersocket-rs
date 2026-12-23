//! Load generator for line-protocol echo servers, used for the numbers in the README. The same
//! client measures every server, such as `examples/bench_echo` and SuperSocket's BenchEcho.
//!
//! ```sh
//! bench pingpong <address> <connections> <seconds> <payload bytes> <pipeline depth> <server pid> <label>
//! bench paced    <address> <connections> <seconds> <payload bytes> <total requests per second> <server pid> <label>
//! bench idle     <address> <connections> <server pid> <label>
//! ```
//!
//! `pingpong` is a closed loop: every connection sends its next requests when it has the replies
//! to the last ones. It prints one `RESULT` line: throughput, latency percentiles, the server's
//! CPU use and memory.
//!
//! `paced` is an open loop: requests are sent at a fixed rate, whether or not the server keeps
//! up, and latencies count from the time a request was due. It prints one line with the latencies
//! and send lags in microseconds:
//!
//! ```text
//! PACED,<label>,<connections>,<target rate>,<achieved requests/s>,<p50>,<p90>,<p99>,<p99.9>,<p99.99>,<max>,<server CPU cores>,<server RSS MB>,<send lag p50>,<send lag p99>,<send lag max>
//! ```
//!
//! - The achieved rate counts the requests that were due in the measured window and answered,
//!   even if the reply came after it.
//! - The send lag is how late the client itself sent a request. It is part of the latencies, so a
//!   large one means that they tell more about the client than about the server.
//! - Requests without a reply 5 seconds after the window, wrong replies and lost connections are
//!   errors, reported on stderr with a nonzero exit status. If replies are missing, the line is
//!   printed all the same, with the latencies of the replies that came.
//! - If over 1% of the replies came only after the window, the server did not keep up, although
//!   the achieved rate may hide it. A line on stderr then says how many replies it really sent
//!   per second: `PACED_LATE,<label>,<replies after the window>,<replies/s in the window>`.
//!
//! `idle` opens the connections, waits, and prints an `IDLE` line with the server's memory per
//! connection.
//!
//! Environment variables:
//!
//! - `BENCH_THREADS`: the number of worker threads (default: the available CPUs). The threads of
//!   `paced`, and of `pingpong` with `BENCH_CLIENT=percore`, never sleep, so give each a CPU of its
//!   own, and preferably one more to the main thread, which wakes up to read the server's CPU time.
//! - `BENCH_CLIENT`: `multithread`, the default, runs `pingpong` on Tokio's multi-thread runtime.
//!   `percore` gives each thread a runtime and connections of its own and keeps it awake, so that
//!   the client reacts at once and does not limit a fast server.
//! - `BENCH_WARMUP_SECONDS`: how long `pingpong` and `paced` run the same load before they start
//!   to measure (default: 0).
//! - `CONNECT_CONCURRENCY`: how many connections are opened at a time (default: 64).
//!
//! See `README.md` in this directory.

mod paced;

use std::{
    collections::BTreeMap,
    env, fs, io,
    net::SocketAddr,
    process::{Command, ExitCode},
    sync::{Arc, Barrier, Mutex, OnceLock},
    thread,
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::Semaphore,
};

fn ps(pid: u32, field: &str) -> String {
    let output = Command::new("ps")
        .args(["-o", &format!("{field}="), "-p", &pid.to_string()])
        .output()
        .expect("ps");
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn clock_ticks_per_sec() -> f64 {
    static TICKS: OnceLock<f64> = OnceLock::new();
    *TICKS.get_or_init(|| {
        let output = Command::new("getconf")
            .arg("CLK_TCK")
            .output()
            .expect("getconf");
        String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse()
            .expect("the clock ticks per second")
    })
}

/// CPU seconds the server used so far. Linux is read from /proc, because its `ps` only has
/// whole seconds; elsewhere `ps` reports `[[hh:]mm:]ss.xx`.
fn server_cpu_secs(pid: u32) -> f64 {
    if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
        // The process name may hold spaces, so count from the last closing parenthesis: utime
        // and stime are the 14th and 15th fields.
        let after_name = stat.rfind(')').expect("the process name") + 2;
        let fields: Vec<&str> = stat[after_name..].split_whitespace().collect();
        let ticks: f64 = fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap();
        return ticks / clock_ticks_per_sec();
    }
    ps(pid, "time").split(':').fold(0.0, |total, part| {
        total * 60.0 + part.parse::<f64>().unwrap()
    })
}

/// Resident memory of the server in MB.
fn server_rss_mb(pid: u32) -> f64 {
    if let Ok(status) = fs::read_to_string(format!("/proc/{pid}/status")) {
        let line = status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .expect("VmRSS");
        let kb: f64 = line.trim().trim_end_matches("kB").trim().parse().unwrap();
        return kb / 1024.0;
    }
    ps(pid, "rss").parse::<f64>().unwrap() / 1024.0
}

struct Connection {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

/// Connects and exchanges one line, so that only connections with a working session count.
async fn open(addr: SocketAddr) -> io::Result<Connection> {
    let stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true)?;
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::with_capacity(8 * 1024, reader);
    writer.write_all(b"hello\r\n").await?;
    let mut line = Vec::new();
    if reader.read_until(b'\n', &mut line).await? != 7 {
        return Err(io::Error::other(
            "connection closed before the handshake echo",
        ));
    }
    Ok(Connection { reader, writer })
}

/// `CONNECT_CONCURRENCY`: how many connections are opened at a time.
fn connect_concurrency() -> usize {
    env::var("CONNECT_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(64)
}

/// `BENCH_THREADS`, if it is set.
fn bench_threads() -> Option<usize> {
    env::var("BENCH_THREADS")
        .ok()
        .and_then(|value| value.parse().ok())
}

/// How many threads a client uses that gives each a runtime of its own.
fn client_threads(connections: usize) -> usize {
    bench_threads()
        .or_else(|| thread::available_parallelism().map(usize::from).ok())
        .unwrap_or(1)
        .clamp(1, connections.max(1))
}

/// `BENCH_WARMUP_SECONDS`: how long the load runs before it is measured.
fn warmup_seconds() -> u64 {
    match env::var("BENCH_WARMUP_SECONDS") {
        Ok(value) => value
            .parse()
            .expect("BENCH_WARMUP_SECONDS must be a whole number of seconds"),
        Err(_) => 0,
    }
}

/// Opens `count` connections, `concurrency` at a time. Failed attempts are retried and counted
/// by error kind.
async fn connect_all(addr: SocketAddr, count: usize, concurrency: usize) -> Vec<Connection> {
    let limit = Arc::new(Semaphore::new(concurrency));
    let failures = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
    let mut connecting = Vec::with_capacity(count);
    for _ in 0..count {
        let permit = limit.clone().acquire_owned().await.unwrap();
        let failures = failures.clone();
        connecting.push(tokio::spawn(async move {
            let _permit = permit;
            loop {
                match open(addr).await {
                    Ok(connection) => return connection,
                    Err(error) => {
                        *failures
                            .lock()
                            .unwrap()
                            .entry(format!("{:?}", error.kind()))
                            .or_default() += 1;
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            }
        }));
    }
    let mut connections = Vec::with_capacity(count);
    for task in connecting {
        connections.push(task.await.unwrap());
    }
    let failures = failures.lock().unwrap();
    if !failures.is_empty() {
        eprintln!("CONNECT_FAILURES,{count},{concurrency},{failures:?}");
    }
    connections
}

async fn round_trip(
    reader: &mut BufReader<OwnedReadHalf>,
    writer: &mut OwnedWriteHalf,
    batch: &[u8],
    depth: usize,
    line: &mut Vec<u8>,
) {
    writer.write_all(batch).await.expect("write failed");
    for _ in 0..depth {
        line.clear();
        let read = reader.read_until(b'\n', line).await.expect("read failed");
        assert_eq!(
            read,
            batch.len() / depth,
            "unexpected echo: {:?}",
            String::from_utf8_lossy(line)
        );
    }
}

/// The `p` quantile of `sorted` nanoseconds, in microseconds; `0.0` when there are no samples.
fn percentile(sorted: &[u64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let index = ((sorted.len() as f64 * p).ceil() as usize).clamp(1, sorted.len()) - 1;
    sorted[index] as f64 / 1000.0
}

/// What `pingpong` sends.
struct ClosedLoop {
    addr: SocketAddr,
    connections: usize,
    seconds: u64,
    payload: usize,
    depth: usize,
}

/// When the load starts and which part of it is measured.
#[derive(Clone, Copy)]
struct Window {
    warmup_at: Instant,
    start_at: Instant,
    end_at: Instant,
}

impl Window {
    fn new(seconds: u64) -> Self {
        let warmup_at = Instant::now() + Duration::from_millis(500);
        let start_at = warmup_at + Duration::from_secs(warmup_seconds());
        Self {
            warmup_at,
            start_at,
            end_at: start_at + Duration::from_secs(seconds),
        }
    }
}

impl ClosedLoop {
    /// The requests that a connection sends at a time.
    fn batch(&self) -> Arc<[u8]> {
        let mut request = vec![b'x'; self.payload];
        request.extend_from_slice(b"\r\n");
        request.repeat(self.depth).into()
    }
}

/// Exchanges batches on one connection and returns the latencies within the window.
async fn drive(connection: Connection, batch: Arc<[u8]>, depth: usize, window: Window) -> Vec<u64> {
    let Connection {
        mut reader,
        mut writer,
    } = connection;
    let mut line = Vec::with_capacity(batch.len() / depth);
    let mut latencies = Vec::with_capacity(1 << 16);
    round_trip(&mut reader, &mut writer, &batch, depth, &mut line).await;
    tokio::time::sleep_until(window.warmup_at.into()).await;
    while Instant::now() < window.start_at {
        round_trip(&mut reader, &mut writer, &batch, depth, &mut line).await;
    }

    while Instant::now() < window.end_at {
        let sent_at = Instant::now();
        round_trip(&mut reader, &mut writer, &batch, depth, &mut line).await;
        latencies.push(sent_at.elapsed().as_nanos() as u64);
    }

    latencies
}

/// The CPU seconds the server used in the window, and its memory at the end of it.
async fn watch_server(pid: u32, window: Window) -> (f64, f64) {
    tokio::time::sleep_until(window.start_at.into()).await;
    let cpu_before = server_cpu_secs(pid);
    tokio::time::sleep_until(window.end_at.into()).await;
    (server_cpu_secs(pid) - cpu_before, server_rss_mb(pid))
}

/// Runs the load on Tokio's multi-thread runtime.
async fn drive_multi_thread(load: &ClosedLoop, pid: u32) -> (Vec<u64>, f64, f64) {
    let connections = connect_all(load.addr, load.connections, connect_concurrency()).await;
    let (batch, window) = (load.batch(), Window::new(load.seconds));
    let tasks: Vec<_> = connections
        .into_iter()
        .map(|connection| tokio::spawn(drive(connection, batch.clone(), load.depth, window)))
        .collect();
    let (cpu_used, rss) = watch_server(pid, window).await;

    let mut latencies = Vec::new();
    for task in tasks {
        latencies.extend(task.await.unwrap());
    }

    (latencies, cpu_used, rss)
}

/// Runs the load on client threads that each have a current-thread runtime and a share of the
/// connections, and that never sleep.
///
/// With few connections, workers of a multi-thread runtime on both sides keep parking and waking
/// each other, and the two processes settle at a fraction of their CPUs. The numbers then tell
/// more about that than about the server. A client that is always awake prevents it.
fn drive_per_core(load: &ClosedLoop, pid: u32) -> (Vec<u64>, f64, f64) {
    let threads = client_threads(load.connections);
    let (connected, window) = (Barrier::new(threads + 1), OnceLock::new());
    let start = || {
        connected.wait();
        *window.get_or_init(|| Window::new(load.seconds))
    };
    let current_thread = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };

    let run_thread = |thread: usize| {
        current_thread().block_on(async {
            let share = (thread..load.connections).step_by(threads).len();
            let concurrency = (connect_concurrency() / threads).max(1);
            let connections = connect_all(load.addr, share, concurrency).await;
            let (batch, window) = (load.batch(), start());
            let tasks: Vec<_> = connections
                .into_iter()
                .map(|connection| {
                    tokio::spawn(drive(connection, batch.clone(), load.depth, window))
                })
                .collect();

            // A task that is always ready keeps the runtime polling the sockets.
            let awake = tokio::spawn(async {
                loop {
                    tokio::task::yield_now().await;
                }
            });
            let mut latencies = Vec::new();
            for task in tasks {
                latencies.extend(task.await.unwrap());
            }
            awake.abort();
            latencies
        })
    };

    thread::scope(|scope| {
        let running: Vec<_> = (0..threads)
            .map(|thread| scope.spawn(move || run_thread(thread)))
            .collect();
        let (cpu_used, rss) = current_thread().block_on(watch_server(pid, start()));
        let latencies = running
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect();
        (latencies, cpu_used, rss)
    })
}

fn pingpong(load: ClosedLoop, pid: u32, label: &str) {
    let (mut latencies, cpu_used, rss) = match env::var("BENCH_CLIENT").as_deref() {
        Ok("percore") => drive_per_core(&load, pid),
        Ok("multithread") | Err(_) => runtime().block_on(drive_multi_thread(&load, pid)),
        Ok(_) => panic!("BENCH_CLIENT must be multithread or percore"),
    };
    latencies.sort_unstable();
    let (conns, depth, secs) = (load.connections, load.depth, load.seconds);
    let requests = (latencies.len() * depth) as f64;
    let rps = requests / secs as f64;
    // label, connections, depth, requests per second, p50, p99, p99.9 and maximum latency in
    // microseconds, server CPU cores used, requests per server CPU second, server RSS in MB
    println!(
        "RESULT,{label},{conns},{depth},{rps:.0},{:.1},{:.1},{:.1},{:.1},{:.2},{:.0},{rss:.1}",
        percentile(&latencies, 0.50),
        percentile(&latencies, 0.99),
        percentile(&latencies, 0.999),
        percentile(&latencies, 1.0),
        cpu_used / secs as f64,
        requests / cpu_used,
    );
}

async fn idle(addr: SocketAddr, conns: usize, pid: u32, label: &str) {
    let rss_before = server_rss_mb(pid);
    let connections = connect_all(addr, conns, connect_concurrency()).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let rss_after = server_rss_mb(pid);
    // label, connections, server RSS before and after in MB, KB per connection
    println!(
        "IDLE,{label},{conns},{rss_before:.1},{rss_after:.1},{:.1}",
        (rss_after - rss_before) * 1024.0 / conns as f64
    );
    // Reset the connections instead of closing them, so that no TIME_WAIT sockets are left to
    // use up the local ports before the next run.
    for Connection { reader, writer } in connections {
        if let Ok(stream) = reader.into_inner().reunite(writer) {
            let _ = socket2::SockRef::from(&stream).set_linger(Some(Duration::ZERO));
        }
    }
}

/// The runtime of the closed-loop modes.
fn runtime() -> tokio::runtime::Runtime {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if let Some(threads) = bench_threads() {
        runtime.worker_threads(threads);
    }
    runtime.enable_all().build().unwrap()
}

const USAGE: &str = "\
usage: bench pingpong <address> <connections> <seconds> <payload> <depth> <pid> <label>
       bench paced <address> <connections> <seconds> <payload> <requests per second> <pid> <label>
       bench idle <address> <connections> <pid> <label>";

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let (Some(mode), Some(addr)) = (args.get(1), args.get(2)) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let addr: SocketAddr = addr.parse().expect("a socket address");
    match mode.as_str() {
        "pingpong" if args.len() == 9 => {
            let seconds: u64 = args[4].parse().expect("seconds");
            let depth: usize = args[6].parse().expect("pipeline depth");
            assert!(seconds >= 1, "seconds must be at least 1");
            assert!(depth >= 1, "pipeline depth must be at least 1");
            let load = ClosedLoop {
                addr,
                connections: args[3].parse().expect("connections"),
                seconds,
                payload: args[5].parse().expect("payload bytes"),
                depth,
            };
            pingpong(load, args[7].parse().expect("server pid"), &args[8]);
        }
        "paced" if args.len() == 9 => {
            let load = paced::Load {
                addr,
                connections: args[3].parse().expect("connections"),
                warmup: warmup_seconds(),
                seconds: args[4].parse().expect("seconds"),
                payload: args[5].parse().expect("payload bytes"),
                rate: args[6].parse().expect("requests per second"),
            };
            assert!(load.connections >= 1, "connections must be at least 1");
            assert!(load.seconds >= 1, "seconds must be at least 1");
            assert!(load.rate >= 1, "requests per second must be at least 1");
            let pid = args[7].parse().expect("server pid");
            if let Err(error) = paced::run(load, pid, &args[8]) {
                eprintln!("ERROR,{},{error}", args[8]);
                return ExitCode::FAILURE;
            }
        }
        "idle" if args.len() == 6 => {
            runtime().block_on(idle(
                addr,
                args[3].parse().expect("connections"),
                args[4].parse().expect("server pid"),
                &args[5],
            ));
        }
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    }

    ExitCode::SUCCESS
}
