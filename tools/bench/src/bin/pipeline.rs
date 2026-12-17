//! One load generator for the Rust and C# session/command/middleware benchmarks.
//! See tools/bench/README.md for the wire contract, the fields of the result and measurement
//! limitations.
//!
//! ```sh
//! pipeline run <address> <connections> <seconds> <payload> <depth> <server pid> <label>
//! pipeline idle <address> <connections> <server pid> <label>
//! pipeline mixed <address> <connections> <seconds> <payload> <server pid> <label>
//! ```
//!
//! `BENCH_THREADS` sets the number of worker threads (default 8) and `BENCH_WARMUP_SECONDS` the
//! warmup (default 5). `mixed` additionally reads `BENCH_REMOTE_PERCENT` (default 10),
//! `BENCH_BROADCAST_SECONDS` (default 1, 0 disables), `BENCH_BROADCAST_MODE` (`locked` or
//! `snapshot`, default `locked`) and `BENCH_CHURN_RATE` (connections/s, default 20, 0 disables).
//! `BENCH_STALL=1` in `mixed` traces the runtime heartbeat, echo progress, broadcast bursts,
//! slow echoes and deliveries (at least 25 ms), and Linux scheduling to stderr.
//! `RT_EVENT_INTERVAL`, `RT_GLOBAL_QUEUE_INTERVAL`, `RT_MAX_IO_EVENTS` and
//! `RT_MAX_IO_EVENTS_BUSY` tune the client's Tokio runtime like the server's in
//! `examples/bench_pipeline`. In a build with `RUSTFLAGS="--cfg tokio_unstable"`, `RT_METRICS=1`
//! adds the client runtime's own scheduler counters to the result as `client_scheduler`, to tell
//! its queueing apart from the server's. The `schedule-latency` feature adds how long the
//! client's woken tasks waited to be polled.

#[path = "../stall.rs"]
mod stall;

use std::{
    env, fs,
    io::{self, Write as _},
    net::SocketAddr,
    process::Command,
    str::FromStr,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpStream, tcp::OwnedReadHalf, tcp::OwnedWriteHalf},
    runtime::{Builder, Runtime},
    sync::{Barrier, Notify, Semaphore, watch},
    task::JoinSet,
    time::{MissedTickBehavior, interval_at, sleep_until, timeout},
};

type BenchResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
const IO_TIMEOUT: Duration = Duration::from_secs(15);
const SAMPLE_STRIDE: usize = 16;

fn process_field(pid: u32, field: &str) -> String {
    let output = Command::new("ps")
        .args(["-o", &format!("{field}="), "-p", &pid.to_string()])
        .output()
        .expect("ps must be available");
    assert!(output.status.success(), "ps failed for process {pid}");
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn cpu_seconds(pid: u32) -> f64 {
    if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
        static TICKS: OnceLock<f64> = OnceLock::new();
        let ticks_per_sec = TICKS.get_or_init(|| {
            let output = Command::new("getconf").arg("CLK_TCK").output().unwrap();
            assert!(output.status.success());
            String::from_utf8(output.stdout)
                .unwrap()
                .trim()
                .parse()
                .unwrap()
        });
        let fields: Vec<_> = stat[stat.rfind(')').unwrap() + 2..]
            .split_whitespace()
            .collect();
        return (fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap())
            / ticks_per_sec;
    }
    process_field(pid, "time")
        .split(':')
        .fold(0.0, |total, part| {
            total * 60.0 + part.parse::<f64>().unwrap()
        })
}

fn rss_mib(pid: u32) -> f64 {
    if let Ok(status) = fs::read_to_string(format!("/proc/{pid}/status")) {
        let value = status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .unwrap();
        return value
            .split_whitespace()
            .next()
            .unwrap()
            .parse::<f64>()
            .unwrap()
            / 1024.0;
    }
    process_field(pid, "rss").parse::<f64>().unwrap() / 1024.0
}

struct Connection {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
    response: Vec<u8>,
}

impl Connection {
    async fn receive(&mut self, expected: &[u8]) -> BenchResult<()> {
        self.response.clear();
        timeout(
            IO_TIMEOUT,
            self.reader.read_until(b'\n', &mut self.response),
        )
        .await??;
        if self.response != expected {
            return Err(io::Error::other(format!(
                "unexpected response: expected {expected:?}, received {:?}",
                self.response
            ))
            .into());
        }
        Ok(())
    }

    async fn exchange(&mut self, request: &[u8], response: &[u8], depth: usize) -> BenchResult<()> {
        timeout(IO_TIMEOUT, self.writer.write_all(request)).await??;
        for _ in 0..depth {
            self.receive(response).await?;
        }
        Ok(())
    }

    async fn open(addr: SocketAddr) -> BenchResult<Self> {
        let stream = timeout(IO_TIMEOUT, TcpStream::connect(addr)).await??;
        stream.set_nodelay(true)?;
        // Avoid exhausting local ephemeral ports between repeated benchmark processes.
        socket2::SockRef::from(&stream).set_linger(Some(Duration::ZERO))?;
        let (reader, writer) = stream.into_split();
        let mut connection = Self {
            reader: BufReader::with_capacity(8192, reader),
            writer,
            response: Vec::with_capacity(128),
        };
        connection.receive(b"READY\r\n").await?;
        connection
            .exchange(b"NAME bench\r\n", b"OK name=bench\r\n", 1)
            .await?;
        Ok(connection)
    }
}

async fn connections(addr: SocketAddr, count: usize) -> BenchResult<Vec<Connection>> {
    let limit = Arc::new(Semaphore::new(64));
    let mut tasks = Vec::with_capacity(count);
    for _ in 0..count {
        let permit = limit.clone().acquire_owned().await?;
        tasks.push(tokio::spawn(async move {
            let _permit = permit;
            Connection::open(addr).await
        }));
    }
    let mut connected = Vec::with_capacity(count);
    for task in tasks {
        connected.push(task.await??);
    }
    Ok(connected)
}

/// The index of the `percent` quantile in `len` sorted values, by the nearest-rank method.
fn rank(len: usize, percent: f64) -> usize {
    ((len as f64 * percent).ceil() as usize).clamp(1, len) - 1
}

/// The `percent` quantile of sorted nanoseconds, in microseconds.
fn percentile(sorted: &[u64], percent: f64) -> f64 {
    sorted[rank(sorted.len(), percent)] as f64 / 1000.0
}

/// Latencies in nanoseconds counted in 10 buckets: below 250 µs, below 500 µs, below 1 ms and
/// so on, doubling up to below 64 ms, and the rest.
fn latency_histogram(samples: &[u64]) -> [u64; 10] {
    let mut histogram = [0; 10];
    for &sample in samples {
        let bucket = match sample / 250_000 {
            0 => 0,
            quarter_milliseconds => {
                (quarter_milliseconds.ilog2() as usize + 1).min(histogram.len() - 1)
            }
        };
        histogram[bucket] += 1;
    }

    histogram
}

/// How evenly the server served the connections: quantiles of the requests each connection
/// completed in the measurement window, and their coefficient of variation (the standard
/// deviation divided by the mean).
fn fairness(mut requests: Vec<u64>) -> serde_json::Value {
    requests.sort_unstable();
    let count = requests.len() as f64;
    let mean = requests.iter().sum::<u64>() as f64 / count;
    let variance = requests
        .iter()
        .map(|&completed| (completed as f64 - mean).powi(2))
        .sum::<f64>()
        / count;
    let at = |percent| requests[rank(requests.len(), percent)];
    json!({
        "min": requests[0], "p1": at(0.01), "p10": at(0.10), "p50": at(0.50), "p90": at(0.90),
        "p99": at(0.99), "max": requests[requests.len() - 1], "cv": variance.sqrt() / mean,
    })
}

struct Options {
    address: SocketAddr,
    connections: usize,
    seconds: u64,
    payload: usize,
    depth: usize,
    pid: u32,
    label: String,
}

async fn measure(options: Options) -> BenchResult<()> {
    let connections = connections(options.address, options.connections).await?;
    let body = "x".repeat(options.payload);
    let request: Arc<[u8]> = format!("ECHO {body}\r\n")
        .repeat(options.depth)
        .into_bytes()
        .into();
    let response: Arc<[u8]> = format!("OK echo={body}\r\n").into_bytes().into();
    let warmup_seconds: u64 = env::var("BENCH_WARMUP_SECONDS")
        .unwrap_or_else(|_| "5".into())
        .parse()?;
    let warmup_end = Instant::now() + Duration::from_secs(warmup_seconds);
    let warmup_finished = Arc::new(Barrier::new(options.connections + 1));
    let (start_tx, start_rx) = watch::channel(None::<Instant>);
    let mut tasks = Vec::with_capacity(options.connections);
    for (index, mut connection) in connections.into_iter().enumerate() {
        let request = request.clone();
        let response = response.clone();
        let warmup_finished = warmup_finished.clone();
        let mut start_rx = start_rx.clone();
        let depth = options.depth;
        let duration = Duration::from_secs(options.seconds);
        tasks.push(tokio::spawn(async move {
            let mut samples = Vec::with_capacity(256);
            let mut warmup_requests = 0;
            while Instant::now() < warmup_end {
                connection.exchange(&request, &response, depth).await?;
                warmup_requests += depth;
            }
            warmup_finished.wait().await;
            start_rx.changed().await?;
            let end = start_rx.borrow().unwrap() + duration;
            let mut batches = 0;
            while Instant::now() < end {
                let sent = Instant::now();
                connection.exchange(&request, &response, depth).await?;
                if batches % SAMPLE_STRIDE == index % SAMPLE_STRIDE {
                    samples.push(sent.elapsed().as_nanos() as u64);
                }
                batches += 1;
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
                connection,
                samples,
                warmup_requests,
                batches * depth,
            ))
        }));
    }
    // No warmup I/O remains when CPU accounting and the shared measurement window start.
    timeout(
        Duration::from_secs(warmup_seconds + 30),
        warmup_finished.wait(),
    )
    .await?;
    let client_cpu_before = cpu_seconds(std::process::id());
    let server_cpu_before = cpu_seconds(options.pid);
    let scheduler_before = SchedulerSnapshot::take();
    let window_start_unix = unix_seconds();
    let started = Instant::now();
    start_tx.send(Some(started))?;
    let mut finished = Vec::with_capacity(options.connections);
    for task in tasks {
        finished.push(task.await??);
    }
    // Include the drain of every final in-flight batch in both elapsed time and request count.
    let elapsed = started.elapsed().as_secs_f64();
    let window_end_unix = unix_seconds();
    let client_scheduler = SchedulerSnapshot::take()
        .zip(scheduler_before)
        .map(|(after, before)| after.since(&before));
    let server_cpu = cpu_seconds(options.pid) - server_cpu_before;
    let client_cpu = cpu_seconds(std::process::id()) - client_cpu_before;
    let server_rss = rss_mib(options.pid);
    let client_rss = rss_mib(std::process::id());
    let mut samples = Vec::new();
    let mut warmup_requests = 0;
    let mut requests = 0;
    let mut per_connection = Vec::with_capacity(finished.len());
    for (mut connection, latencies, warmed, measured) in finished {
        per_connection.push(measured as u64);
        let count = warmed + measured;
        let expected = format!("OK count={count}\r\n");
        connection
            .exchange(b"STATS\r\n", expected.as_bytes(), 1)
            .await?;
        warmup_requests += warmed;
        requests += measured;
        samples.extend(latencies);
    }
    if samples.is_empty() || server_cpu <= 0.0 {
        return Err(io::Error::other("empty measurement or unavailable CPU accounting").into());
    }
    samples.sort_unstable();
    let mean_us = samples.iter().sum::<u64>() as f64 / samples.len() as f64 / 1000.0;
    println!(
        "{}",
        json!({
            "kind": "result", "label": options.label, "connections": options.connections,
            "depth": options.depth, "payload_bytes": options.payload, "seconds": elapsed,
            "warmup_seconds": warmup_seconds, "warmup_requests": warmup_requests,
            "requests": requests, "rps": requests as f64 / elapsed,
            "p50_us": percentile(&samples, 0.50), "p99_us": percentile(&samples, 0.99),
            "p999_us": percentile(&samples, 0.999), "sampled_max_us": *samples.last().unwrap() as f64 / 1000.0,
            "sample_stride": SAMPLE_STRIDE, "sample_count": samples.len(),
            "server_cpu_cores": server_cpu / elapsed, "client_cpu_cores": client_cpu / elapsed,
            "requests_per_cpu_second": requests as f64 / server_cpu,
            "server_rss_mib": server_rss, "client_rss_mib": client_rss,
            "validated_echo_count": requests + warmup_requests,
            "mean_us": mean_us,
            "p10_us": percentile(&samples, 0.10), "p25_us": percentile(&samples, 0.25),
            "p75_us": percentile(&samples, 0.75), "p90_us": percentile(&samples, 0.90),
            "p95_us": percentile(&samples, 0.95),
            "latency_histogram_250us_doubling": latency_histogram(&samples),
            "per_connection_requests": fairness(per_connection),
            "window_start_unix": window_start_unix, "window_end_unix": window_end_unix,
            "client_scheduler": client_scheduler,
        })
    );
    Ok(())
}

async fn idle(address: SocketAddr, count: usize, pid: u32, label: &str) -> BenchResult<()> {
    let before = median_rss(pid).await;
    let mut connected = connections(address, count).await?;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let after = median_rss(pid).await;
    // Sample first, then prove the measured sessions remain connected, named, and unused.
    for connection in &mut connected {
        connection
            .exchange(b"STATS\r\n", b"OK count=0\r\n", 1)
            .await?;
        connection
            .exchange(b"WHOAMI\r\n", b"OK name=bench\r\n", 1)
            .await?;
    }
    println!(
        "{}",
        json!({
            "kind": "idle", "label": label, "connections": count,
            "before_mib": before, "after_mib": after,
            "incremental_kib_per_connection": (after - before) * 1024.0 / count as f64,
        })
    );
    drop(connected);
    Ok(())
}

async fn median_rss(pid: u32) -> f64 {
    let mut readings = Vec::with_capacity(5);
    for _ in 0..5 {
        readings.push(rss_mib(pid));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    readings.sort_by(f64::total_cmp);
    readings[2]
}

async fn run(client_threads: usize) -> BenchResult<()> {
    let args: Vec<_> = env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("run") if args.len() == 9 => {
            let options = Options {
                address: args[2].parse()?, connections: args[3].parse()?, seconds: args[4].parse()?,
                payload: args[5].parse()?, depth: args[6].parse()?, pid: args[7].parse()?, label: args[8].clone(),
            };
            assert!(options.connections > 0 && options.seconds > 0 && options.depth > 0);
            assert!((1..=4000).contains(&options.payload));
            measure(options).await
        }
        Some("idle") if args.len() == 6 => {
            let count = args[3].parse()?;
            assert!(count > 0);
            idle(args[2].parse()?, count, args[4].parse()?, &args[5]).await
        }
        Some("mixed") if args.len() == 8 => {
            let options = MixedOptions::parse(&args, client_threads)?;
            if stall::enabled() {
                stall::observe();
                stall::heartbeat("client".into());
                let result = mixed::<true>(options).await;
                for (end, index, us, burst) in SLOW_ECHOES.lock().unwrap().drain(..) {
                    eprintln!("STALL echo {end} {index} {us} {burst}");
                }

                result
            } else {
                mixed::<false>(options).await
            }
        }
        _ => Err(io::Error::other(
            "usage: pipeline run <address> <connections> <seconds> <payload> <depth> <server pid> <label>\n       pipeline idle <address> <connections> <server pid> <label>\n       pipeline mixed <address> <connections> <seconds> <payload> <server pid> <label>"
        ).into()),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BroadcastMode {
    Locked,
    Snapshot,
}

impl BroadcastMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::Snapshot => "snapshot",
        }
    }
}

struct MixedOptions {
    address: SocketAddr,
    connections: usize,
    local_connections: usize,
    remote_connections: usize,
    seconds: u64,
    warmup_seconds: u64,
    payload: usize,
    pid: u32,
    label: String,
    remote_percent: f64,
    broadcast_seconds: f64,
    broadcast_mode: BroadcastMode,
    churn_rate: f64,
    client_threads: usize,
}

impl MixedOptions {
    fn parse(args: &[String], client_threads: usize) -> BenchResult<Self> {
        let address: SocketAddr = args[2].parse()?;
        let connections: usize = args[3].parse()?;
        let seconds: u64 = args[4].parse()?;
        let payload: usize = args[5].parse()?;
        let pid: u32 = args[6].parse()?;
        let label = args[7].clone();
        if connections == 0 || seconds == 0 {
            return Err("connections and seconds must be positive integers".into());
        }

        if !(1..=4000).contains(&payload) {
            return Err("payload must be in 1..=4000".into());
        }

        let warmup_seconds: u64 = env::var("BENCH_WARMUP_SECONDS")
            .unwrap_or_else(|_| "5".into())
            .parse()?;
        let remote_percent = env_f64_in_range("BENCH_REMOTE_PERCENT", 10.0, 0.0, 100.0)?;
        let broadcast_seconds = env_non_negative_f64("BENCH_BROADCAST_SECONDS", 1.0)?;
        let broadcast_mode = match env::var("BENCH_BROADCAST_MODE").as_deref() {
            Err(env::VarError::NotPresent) | Ok("locked") => BroadcastMode::Locked,
            Ok("snapshot") => BroadcastMode::Snapshot,
            _ => return Err("BENCH_BROADCAST_MODE must be locked or snapshot".into()),
        };
        let churn_rate = env_non_negative_f64("BENCH_CHURN_RATE", 20.0)?;
        let remote_connections = remote_connection_count(connections, remote_percent)?;
        let local_connections = connections - remote_connections;

        Ok(Self {
            address,
            connections,
            local_connections,
            remote_connections,
            seconds,
            warmup_seconds,
            payload,
            pid,
            label,
            remote_percent,
            broadcast_seconds,
            broadcast_mode,
            churn_rate,
            client_threads,
        })
    }
}

fn env_non_negative_f64(name: &str, default: f64) -> BenchResult<f64> {
    let value = match env::var(name) {
        Ok(value) => value,
        Err(env::VarError::NotPresent) => return Ok(default),
        Err(error) => return Err(format!("{name}: {error}").into()),
    };
    match value.parse::<f64>() {
        Ok(number) if number.is_finite() && number >= 0.0 => Ok(number),
        _ => Err(format!("{name} must be a non-negative number").into()),
    }
}

fn env_f64_in_range(name: &str, default: f64, min: f64, max: f64) -> BenchResult<f64> {
    let number = env_non_negative_f64(name, default)?;
    if !(min..=max).contains(&number) {
        return Err(format!("{name} must be in {min}..={max}").into());
    }

    Ok(number)
}

fn remote_connection_count(connections: usize, remote_percent: f64) -> BenchResult<usize> {
    if remote_percent == 0.0 {
        return Ok(0);
    }

    if connections < 2 {
        return Err(
            "mixed mode with BENCH_REMOTE_PERCENT > 0 requires at least 2 connections".into(),
        );
    }

    let count = ((connections as f64) * (remote_percent / 100.0)).round() as usize;
    Ok(count.clamp(1, connections))
}

/// Spreads `remote_count` remote senders evenly across `0..total` connections.
fn is_remote_worker(index: usize, total: usize, remote_count: usize) -> bool {
    if remote_count == 0 {
        return false;
    }

    ((index + 1) * remote_count) / total > (index * remote_count) / total
}

/// Chooses the target peer for `sender` at iteration `step`, cycling through every other worker.
fn peer_index(sender: usize, total: usize, step: u64) -> usize {
    debug_assert!(total >= 2);
    let offset = 1 + (step as usize % (total - 1));
    (sender + offset) % total
}

fn now_ns(epoch: Instant) -> u64 {
    epoch.elapsed().as_nanos() as u64
}

fn format_relay_request(
    buf: &mut Vec<u8>,
    peer: usize,
    phase: u8,
    send_ns: u64,
    payload_bytes: usize,
) {
    buf.clear();
    let _ = write!(buf, "RELAY w_{peer} ");
    let start = buf.len();
    let _ = write!(buf, "r{phase}_{send_ns:x}");
    pad_payload(buf, start, payload_bytes);
    buf.extend_from_slice(b"\r\n");
}

fn format_broadcast_request(
    buf: &mut Vec<u8>,
    mode: BroadcastMode,
    burst_id: u64,
    phase: u8,
    send_ns: u64,
    payload_bytes: usize,
) {
    buf.clear();
    let _ = write!(buf, "BROADCAST {} ", mode.as_str());
    let start = buf.len();
    let _ = write!(buf, "b{phase}_{burst_id}_{send_ns:x}");
    pad_payload(buf, start, payload_bytes);
    buf.extend_from_slice(b"\r\n");
}

fn pad_payload(buf: &mut Vec<u8>, payload_start: usize, target_bytes: usize) {
    let current = buf.len() - payload_start;
    if target_bytes > current {
        buf.push(b':');
        let pad = target_bytes - current - 1;
        buf.resize(buf.len() + pad, b'x');
    }
}

/// Parses a delivered `RELAY <payload>\r\n` line into `(phase, send_ns)`.
fn parse_relay_push(line: &[u8]) -> Option<(u8, u64)> {
    let payload = line.strip_prefix(b"RELAY ")?.strip_suffix(b"\r\n")?;
    let header = match payload.iter().position(|&byte| byte == b':') {
        Some(at) => &payload[..at],
        None => payload,
    };
    let text = std::str::from_utf8(header).ok()?;
    let rest = text.strip_prefix('r')?;
    let (phase, send_hex) = rest.split_once('_')?;
    let phase = match phase {
        "0" => 0,
        "1" => 1,
        _ => return None,
    };
    let send_ns = u64::from_str_radix(send_hex, 16).ok()?;
    Some((phase, send_ns))
}

/// Parses a delivered `BROADCAST <payload>\r\n` line into `(phase, burst_id, send_ns)`.
fn parse_broadcast_push(line: &[u8]) -> Option<(u8, u64, u64)> {
    let payload = line.strip_prefix(b"BROADCAST ")?.strip_suffix(b"\r\n")?;
    let header = match payload.iter().position(|&byte| byte == b':') {
        Some(at) => &payload[..at],
        None => payload,
    };
    let text = std::str::from_utf8(header).ok()?;
    let rest = text.strip_prefix('b')?;
    let (phase, rest) = rest.split_once('_')?;
    let phase = match phase {
        "0" => 0,
        "1" => 1,
        _ => return None,
    };
    let (burst_dec, send_hex) = rest.split_once('_')?;
    let burst_id = burst_dec.parse().ok()?;
    let send_ns = u64::from_str_radix(send_hex, 16).ok()?;
    Some((phase, burst_id, send_ns))
}

/// Parses `OK broadcast reached=<n> refused=<m>\r\n`.
fn parse_broadcast_reply(line: &[u8]) -> Option<(u64, u64)> {
    let text = std::str::from_utf8(line).ok()?.strip_suffix("\r\n")?;
    let rest = text.strip_prefix("OK broadcast ")?;
    let mut reached = None;
    let mut refused = None;
    for part in rest.split(' ') {
        if let Some(value) = part.strip_prefix("reached=") {
            reached = value.parse().ok();
        } else if let Some(value) = part.strip_prefix("refused=") {
            refused = value.parse().ok();
        }
    }

    Some((reached?, refused?))
}

/// Cancel-safe CRLF line reader for mixed connections whose sockets receive pushed lines at any
/// time, including while waiting on phase transitions.
struct LineReader {
    stream: OwnedReadHalf,
    buf: Vec<u8>,
    pos: usize,
    scratch: Box<[u8]>,
}

impl LineReader {
    fn new(stream: OwnedReadHalf) -> Self {
        Self {
            stream,
            buf: Vec::with_capacity(4096),
            pos: 0,
            scratch: vec![0u8; 4096].into_boxed_slice(),
        }
    }

    async fn read_line(&mut self, out: &mut Vec<u8>) -> io::Result<bool> {
        out.clear();
        loop {
            if let Some(rel) = self.buf[self.pos..].iter().position(|&byte| byte == b'\n') {
                let end = self.pos + rel + 1;
                out.extend_from_slice(&self.buf[self.pos..end]);
                self.pos = end;
                if self.pos == self.buf.len() {
                    self.buf.clear();
                    self.pos = 0;
                }

                return Ok(true);
            }

            if self.pos > 0 {
                let remaining = self.buf.len() - self.pos;
                self.buf.copy_within(self.pos.., 0);
                self.buf.truncate(remaining);
                self.pos = 0;
            }

            let read = self.stream.read(&mut self.scratch).await?;
            if read == 0 {
                if self.buf.is_empty() {
                    return Ok(false);
                }

                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed mid-line",
                ));
            }

            self.buf.extend_from_slice(&self.scratch[..read]);
        }
    }
}

enum ExchangeError {
    Timeout,
    Io,
}

struct MixedConnection {
    reader: LineReader,
    writer: OwnedWriteHalf,
}

impl MixedConnection {
    async fn open_named(addr: SocketAddr, name: &str) -> BenchResult<Self> {
        let mut conn = Self::connect(addr).await?;
        let mut line = Vec::with_capacity(128);
        timeout(
            IO_TIMEOUT,
            conn.expect_reply_skip_pushes(b"READY\r\n", &mut line),
        )
        .await??;
        let request = format!("NAME {name}\r\n");
        let expected = format!("OK name={name}\r\n");
        timeout(IO_TIMEOUT, conn.writer.write_all(request.as_bytes())).await??;
        timeout(
            IO_TIMEOUT,
            conn.expect_reply_skip_pushes(expected.as_bytes(), &mut line),
        )
        .await??;
        Ok(conn)
    }

    async fn connect(addr: SocketAddr) -> io::Result<Self> {
        let stream = timeout(IO_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timed out"))??;
        stream.set_nodelay(true)?;

        // Avoid exhausting local ephemeral ports between repeated runs and during churn.
        socket2::SockRef::from(&stream).set_linger(Some(Duration::ZERO))?;
        let (reader, writer) = stream.into_split();
        Ok(Self {
            reader: LineReader::new(reader),
            writer,
        })
    }

    /// Reads until the next non-push line and checks that it matches `expected`.
    async fn expect_reply_skip_pushes(
        &mut self,
        expected: &[u8],
        buf: &mut Vec<u8>,
    ) -> io::Result<()> {
        loop {
            if !self.reader.read_line(buf).await? {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("EOF waiting for {expected:?}"),
                ));
            }

            if buf.starts_with(b"RELAY ") || buf.starts_with(b"BROADCAST ") {
                continue;
            }

            if buf.as_slice() != expected {
                return Err(io::Error::other(format!(
                    "unexpected response: expected {expected:?}, received {buf:?}"
                )));
            }

            return Ok(());
        }
    }

    /// Writes `request` and reads lines until a non-push reply arrives, forwarding any pushed
    /// `RELAY` or `BROADCAST` lines to `on_push`.
    async fn exchange_with_pushes<F>(
        &mut self,
        request: &[u8],
        buf: &mut Vec<u8>,
        mut on_push: F,
    ) -> Result<(), ExchangeError>
    where
        F: FnMut(&[u8]),
    {
        let work = async {
            self.writer
                .write_all(request)
                .await
                .map_err(|_| ExchangeError::Io)?;
            loop {
                match self.reader.read_line(buf).await {
                    Ok(true) => {
                        if buf.starts_with(b"RELAY ") || buf.starts_with(b"BROADCAST ") {
                            on_push(buf);
                            continue;
                        }

                        return Ok(());
                    }
                    Ok(false) | Err(_) => return Err(ExchangeError::Io),
                }
            }
        };
        match timeout(IO_TIMEOUT, work).await {
            Ok(result) => result,
            Err(_) => Err(ExchangeError::Timeout),
        }
    }
}

/// Phase gate that resolves once every participant arrives or drops.
struct CountDown {
    remaining: AtomicUsize,
    done: watch::Sender<bool>,
}

impl CountDown {
    fn new(count: usize) -> Self {
        Self {
            remaining: AtomicUsize::new(count),
            done: watch::Sender::new(count == 0),
        }
    }

    fn arrive(&self) {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.done.send_replace(true);
        }
    }

    fn subscribe(&self) -> watch::Receiver<bool> {
        self.done.subscribe()
    }

    async fn wait(&self) {
        let mut rx = self.done.subscribe();
        let _ = rx.wait_for(|done| *done).await;
    }
}

struct CountDownGuard(Option<Arc<CountDown>>);

impl CountDownGuard {
    fn new(gate: Arc<CountDown>) -> Self {
        Self(Some(gate))
    }

    fn arrive(&mut self) {
        if let Some(gate) = self.0.take() {
            gate.arrive();
        }
    }
}

impl Drop for CountDownGuard {
    fn drop(&mut self) {
        self.arrive();
    }
}

struct DecrementOnDrop(Arc<AtomicUsize>);

impl Drop for DecrementOnDrop {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Tracks active measured broadcast bursts so local `ECHO` requests that overlap a burst can be
/// tagged with two atomic loads and no locking.
struct BurstTracker {
    /// Even when idle, odd while a burst is in flight.
    state: AtomicU64,
    /// ID of the active measured burst (0 when idle).
    current_id: AtomicU64,
    /// Worker deliveries observed for `current_id`.
    delivered: AtomicUsize,
    delivery_notify: Notify,
}

impl BurstTracker {
    fn new() -> Self {
        Self {
            state: AtomicU64::new(0),
            current_id: AtomicU64::new(0),
            delivered: AtomicUsize::new(0),
            delivery_notify: Notify::new(),
        }
    }

    fn state(&self) -> u64 {
        self.state.load(Ordering::Acquire)
    }

    fn overlapped(before: u64, after: u64) -> bool {
        (before & 1 == 1) || (after & 1 == 1) || before != after
    }

    fn begin(self: &Arc<Self>, burst_id: u64) -> BurstGuard {
        self.delivered.store(0, Ordering::Relaxed);
        self.current_id.store(burst_id, Ordering::Release);
        self.state.fetch_add(1, Ordering::Release);
        BurstGuard {
            tracker: self.clone(),
        }
    }

    fn record_delivery(&self, burst_id: u64) {
        if self.current_id.load(Ordering::Acquire) == burst_id {
            self.delivered.fetch_add(1, Ordering::Release);
            self.delivery_notify.notify_one();
        }
    }

    async fn wait_for_deliveries(&self, expected: usize, max_wait: Duration, tail_wait: Duration) {
        if expected == 0 {
            return;
        }

        let deadline = Instant::now() + max_wait;
        loop {
            let notified = self.delivery_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let seen = self.delivered.load(Ordering::Acquire);
            if seen >= expected {
                return;
            }

            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return;
            };

            let step = if seen > 0 {
                remaining.min(tail_wait)
            } else {
                remaining
            };
            if timeout(step, notified).await.is_err() {
                return;
            }
        }
    }
}

struct BurstGuard {
    tracker: Arc<BurstTracker>,
}

impl Drop for BurstGuard {
    fn drop(&mut self) {
        self.tracker.current_id.store(0, Ordering::Release);
        self.tracker.state.fetch_add(1, Ordering::Release);
    }
}

#[derive(Default)]
struct WorkerStats {
    completed_requests: u64,
    local_samples: Vec<u64>,
    local_errors: u64,
    local_timeouts: u64,
    local_during_burst_samples: Vec<u64>,
    local_during_burst_errors: u64,
    local_during_burst_timeouts: u64,
    remote_samples: Vec<u64>,
    remote_sent_ok: u64,
    remote_errors: u64,
    remote_timeouts: u64,
    broadcast_samples: Vec<u64>,
    broadcast_errors: u64,
}

#[derive(Default)]
struct BroadcastControlStats {
    bursts: u64,
    reached: u64,
    refused: u64,
    min_reached: Option<u64>,
    max_reached: Option<u64>,
    errors: u64,
    timeouts: u64,
}

#[derive(Default)]
struct ChurnStats {
    samples: Vec<u64>,
    errors: u64,
    timeouts: u64,
}

fn handle_measured_push(
    line: &[u8],
    epoch: Instant,
    burst_tracker: &BurstTracker,
    stats: &mut WorkerStats,
) {
    let recv_ns = now_ns(epoch);
    if line.starts_with(b"RELAY ") {
        match parse_relay_push(line) {
            Some((1, send_ns)) => stats.remote_samples.push(recv_ns.saturating_sub(send_ns)),
            Some((0, _)) => {}
            _ => stats.remote_errors += 1,
        }
    } else if line.starts_with(b"BROADCAST ") {
        match parse_broadcast_push(line) {
            Some((1, burst_id, send_ns)) => {
                stats
                    .broadcast_samples
                    .push(recv_ns.saturating_sub(send_ns));
                burst_tracker.record_delivery(burst_id);
            }
            Some((0, _, _)) => {}
            _ => stats.broadcast_errors += 1,
        }
    }
}

struct WorkerContext {
    index: usize,
    total_connections: usize,
    is_remote: bool,
    payload: usize,
    warmup_end: Option<Instant>,
    duration: Duration,
    epoch: Instant,
    echo_request: Arc<[u8]>,
    echo_response: Arc<[u8]>,
    burst_tracker: Arc<BurstTracker>,
    live_workers: Arc<AtomicUsize>,
    warmup_failed: Arc<AtomicBool>,
    warmup_senders_done: Arc<CountDown>,
    warmup_drained: Arc<CountDown>,
    start_rx: watch::Receiver<Option<Instant>>,
    measure_senders_done: Arc<CountDown>,
}

// Only slow samples enter this buffer. Emit them after the workload so thousands
// of simultaneous completions do not serialize on stderr during a stall.
static SLOW_ECHOES: std::sync::Mutex<Vec<(u64, usize, u64, bool)>> =
    std::sync::Mutex::new(Vec::new());

async fn run_mixed_worker<const TRACE: bool>(
    mut conn: MixedConnection,
    mut ctx: WorkerContext,
) -> BenchResult<(MixedConnection, WorkerStats)> {
    let _live = DecrementOnDrop(ctx.live_workers.clone());
    let mut warmup_senders_guard = CountDownGuard::new(ctx.warmup_senders_done.clone());
    let mut warmup_drained_guard = CountDownGuard::new(ctx.warmup_drained.clone());
    let mut measure_senders_guard = CountDownGuard::new(ctx.measure_senders_done.clone());
    let mut stats = WorkerStats::default();
    let mut line_buf = Vec::with_capacity(ctx.payload + 64);
    let mut req_buf = Vec::with_capacity(ctx.payload + 64);
    let whoami_expected = format!("OK name=w_{}\r\n", ctx.index).into_bytes();

    if let Some(warmup_end) = ctx.warmup_end {
        let mut step = 0u64;
        while Instant::now() < warmup_end {
            let result = if ctx.is_remote {
                let peer = peer_index(ctx.index, ctx.total_connections, step);
                step += 1;
                format_relay_request(&mut req_buf, peer, 0, now_ns(ctx.epoch), ctx.payload);
                conn.exchange_with_pushes(&req_buf, &mut line_buf, |_| {})
                    .await
                    .and_then(|()| {
                        if line_buf == b"OK relay\r\n" || line_buf.starts_with(b"ERR ") {
                            Ok(())
                        } else {
                            Err(ExchangeError::Io)
                        }
                    })
            } else {
                conn.exchange_with_pushes(&ctx.echo_request, &mut line_buf, |_| {})
                    .await
                    .and_then(|()| {
                        if line_buf.as_slice() == &*ctx.echo_response {
                            Ok(())
                        } else {
                            Err(ExchangeError::Io)
                        }
                    })
            };
            if result.is_err() {
                ctx.warmup_failed.store(true, Ordering::Release);
                return Err(io::Error::other("worker failed during warmup").into());
            }
        }

        warmup_senders_guard.arrive();
        let mut senders_rx = ctx.warmup_senders_done.subscribe();
        let drained = timeout(IO_TIMEOUT, async {
            loop {
                tokio::select! {
                    biased;
                    _ = senders_rx.wait_for(|done| *done) => break Ok(()),
                    read = conn.reader.read_line(&mut line_buf) => match read {
                        Ok(true) => {}
                        Ok(false) => break Err(io::Error::other("EOF during warmup drain")),
                        Err(error) => break Err(error),
                    }
                }
            }
        })
        .await;
        if !matches!(drained, Ok(Ok(()))) {
            ctx.warmup_failed.store(true, Ordering::Release);
            return Err(io::Error::other("warmup drain failed").into());
        }

        let fenced = conn
            .exchange_with_pushes(b"WHOAMI\r\n", &mut line_buf, |_| {})
            .await
            .is_ok()
            && line_buf == whoami_expected;
        if !fenced {
            ctx.warmup_failed.store(true, Ordering::Release);
            return Err(io::Error::other("warmup fence failed").into());
        }
    }

    warmup_senders_guard.arrive();
    warmup_drained_guard.arrive();

    if ctx.start_rx.changed().await.is_err() {
        return Ok((conn, stats));
    }

    let Some(started) = *ctx.start_rx.borrow() else {
        return Ok((conn, stats));
    };

    let end = started + ctx.duration;
    let mut step = 0u64;
    let mut broken = false;
    while Instant::now() < end {
        if ctx.is_remote {
            let peer = peer_index(ctx.index, ctx.total_connections, step);
            step += 1;
            format_relay_request(&mut req_buf, peer, 1, now_ns(ctx.epoch), ctx.payload);
            match conn
                .exchange_with_pushes(&req_buf, &mut line_buf, |push| {
                    handle_measured_push(push, ctx.epoch, &ctx.burst_tracker, &mut stats);
                })
                .await
            {
                Ok(()) if line_buf == b"OK relay\r\n" => {
                    stats.completed_requests += 1;
                    stats.remote_sent_ok += 1;
                }
                Ok(()) if line_buf.starts_with(b"ERR ") => {
                    stats.remote_errors += 1;
                }
                Ok(()) | Err(ExchangeError::Io) => {
                    stats.remote_errors += 1;
                    broken = true;
                    break;
                }
                Err(ExchangeError::Timeout) => {
                    stats.remote_timeouts += 1;
                    broken = true;
                    break;
                }
            }
        } else {
            let burst_before = ctx.burst_tracker.state();
            let sent = Instant::now();
            if TRACE {
                stall::progress(sent);
            }

            let outcome = conn
                .exchange_with_pushes(&ctx.echo_request, &mut line_buf, |push| {
                    handle_measured_push(push, ctx.epoch, &ctx.burst_tracker, &mut stats);
                })
                .await;
            let burst_after = ctx.burst_tracker.state();
            let in_burst = BurstTracker::overlapped(burst_before, burst_after);
            match outcome {
                Ok(()) if line_buf.as_slice() == &*ctx.echo_response => {
                    let latency_ns = sent.elapsed().as_nanos() as u64;
                    stats.completed_requests += 1;
                    if TRACE && latency_ns >= 25_000_000 {
                        let end = stall::now();
                        SLOW_ECHOES.lock().unwrap().push((
                            end,
                            ctx.index,
                            latency_ns / 1000,
                            in_burst,
                        ));
                    }

                    stats.local_samples.push(latency_ns);
                    if in_burst {
                        stats.local_during_burst_samples.push(latency_ns);
                    }
                }
                Ok(()) | Err(ExchangeError::Io) => {
                    stats.local_errors += 1;
                    if in_burst {
                        stats.local_during_burst_errors += 1;
                    }

                    broken = true;
                    break;
                }
                Err(ExchangeError::Timeout) => {
                    stats.local_timeouts += 1;
                    if in_burst {
                        stats.local_during_burst_timeouts += 1;
                    }

                    broken = true;
                    break;
                }
            }
        }
    }

    measure_senders_guard.arrive();
    if !broken {
        let mut senders_rx = ctx.measure_senders_done.subscribe();
        let drained = timeout(IO_TIMEOUT, async {
            loop {
                tokio::select! {
                    biased;
                    _ = senders_rx.wait_for(|done| *done) => break Ok(()),
                    read = conn.reader.read_line(&mut line_buf) => match read {
                        Ok(true) => {
                            handle_measured_push(
                                &line_buf,
                                ctx.epoch,
                                &ctx.burst_tracker,
                                &mut stats,
                            );
                        }
                        Ok(false) => break Err(()),
                        Err(_) => break Err(()),
                    }
                }
            }
        })
        .await;
        // A connection that cannot be drained may have lost relays or broadcasts that their
        // senders counted as delivered, so the run must not report it as clean.
        match drained {
            Ok(Ok(())) => {
                // Every relay and broadcast acked before `measure_senders_done` is already in
                // this session's FIFO SendQueue, so this WHOAMI reply arrives strictly after
                // them.
                let confirmed = conn
                    .exchange_with_pushes(b"WHOAMI\r\n", &mut line_buf, |push| {
                        handle_measured_push(push, ctx.epoch, &ctx.burst_tracker, &mut stats);
                    })
                    .await;
                // Any line that is not a push ends the exchange, so the reply itself is checked.
                match confirmed {
                    Ok(_) if line_buf == whoami_expected => {}
                    Ok(_) | Err(ExchangeError::Io) => stats.local_errors += 1,
                    Err(ExchangeError::Timeout) => stats.local_timeouts += 1,
                }
            }
            Ok(Err(())) => stats.local_errors += 1,
            Err(_) => stats.local_timeouts += 1,
        }
    }

    Ok((conn, stats))
}

struct ControlContext {
    mode: BroadcastMode,
    interval: Duration,
    payload: usize,
    warmup_end: Option<Instant>,
    duration: Duration,
    epoch: Instant,
    burst_tracker: Arc<BurstTracker>,
    live_workers: Arc<AtomicUsize>,
    warmup_failed: Arc<AtomicBool>,
    warmup_senders_done: Arc<CountDown>,
    warmup_drained: Arc<CountDown>,
    start_rx: watch::Receiver<Option<Instant>>,
    measure_senders_done: Arc<CountDown>,
}

async fn run_broadcast_control<const TRACE: bool>(
    mut conn: MixedConnection,
    mut ctx: ControlContext,
) -> BenchResult<(MixedConnection, BroadcastControlStats)> {
    let mut warmup_senders_guard = CountDownGuard::new(ctx.warmup_senders_done.clone());
    let mut warmup_drained_guard = CountDownGuard::new(ctx.warmup_drained.clone());
    let mut measure_senders_guard = CountDownGuard::new(ctx.measure_senders_done.clone());
    let mut stats = BroadcastControlStats::default();
    let mut req_buf = Vec::with_capacity(ctx.payload + 64);
    let mut line_buf = Vec::with_capacity(ctx.payload + 64);

    if let Some(warmup_end) = ctx.warmup_end {
        let mut next = Instant::now() + (ctx.interval / 2).min(Duration::from_secs(1));
        let mut burst_id = 0u64;
        while next < warmup_end {
            sleep_until(next.into()).await;
            if Instant::now() >= warmup_end {
                break;
            }

            burst_id += 1;
            format_broadcast_request(
                &mut req_buf,
                ctx.mode,
                burst_id,
                0,
                now_ns(ctx.epoch),
                ctx.payload,
            );
            let ok = conn
                .exchange_with_pushes(&req_buf, &mut line_buf, |_| {})
                .await
                .is_ok()
                && parse_broadcast_reply(&line_buf).is_some();
            if !ok {
                ctx.warmup_failed.store(true, Ordering::Release);
                return Err(io::Error::other("broadcast control failed during warmup").into());
            }

            next += ctx.interval;
        }

        warmup_senders_guard.arrive();
        let mut senders_rx = ctx.warmup_senders_done.subscribe();
        let drained = timeout(IO_TIMEOUT, async {
            loop {
                tokio::select! {
                    biased;
                    _ = senders_rx.wait_for(|done| *done) => break Ok(()),
                    read = conn.reader.read_line(&mut line_buf) => match read {
                        Ok(true) => {}
                        Ok(false) => break Err(()),
                        Err(_) => break Err(()),
                    }
                }
            }
        })
        .await;
        if !matches!(drained, Ok(Ok(()))) {
            ctx.warmup_failed.store(true, Ordering::Release);
            return Err(io::Error::other("broadcast control warmup drain failed").into());
        }

        let fenced = conn
            .exchange_with_pushes(b"WHOAMI\r\n", &mut line_buf, |_| {})
            .await
            .is_ok()
            && line_buf == b"OK name=ctrl_0\r\n";
        if !fenced {
            ctx.warmup_failed.store(true, Ordering::Release);
            return Err(io::Error::other("broadcast control warmup fence failed").into());
        }
    }

    warmup_senders_guard.arrive();
    warmup_drained_guard.arrive();

    if ctx.start_rx.changed().await.is_err() {
        return Ok((conn, stats));
    }

    let Some(started) = *ctx.start_rx.borrow() else {
        return Ok((conn, stats));
    };

    let end = started + ctx.duration;
    let first_offset = (ctx.interval / 2).min(ctx.duration / 2);
    let mut next_burst = started + first_offset;
    let mut burst_id = 0u64;
    let max_wait = (ctx.interval / 2).min(Duration::from_secs(2));
    let tail_wait = Duration::from_millis(50);

    while next_burst < end {
        sleep_until(next_burst.into()).await;
        if Instant::now() >= end {
            break;
        }

        burst_id += 1;
        let burst_guard = ctx.burst_tracker.begin(burst_id);
        let send_ns = now_ns(ctx.epoch);
        format_broadcast_request(&mut req_buf, ctx.mode, burst_id, 1, send_ns, ctx.payload);
        let mut control_seen = false;
        let outcome = conn
            .exchange_with_pushes(&req_buf, &mut line_buf, |push| {
                if let Some((1, id, _)) = parse_broadcast_push(push) {
                    if id == burst_id {
                        control_seen = true;
                    }
                }
            })
            .await;
        match outcome {
            Ok(()) => {
                if let Some((reached, refused)) = parse_broadcast_reply(&line_buf) {
                    stats.bursts += 1;
                    stats.reached += reached;
                    stats.refused += refused;
                    stats.min_reached = Some(
                        stats
                            .min_reached
                            .map_or(reached, |current| current.min(reached)),
                    );
                    stats.max_reached = Some(
                        stats
                            .max_reached
                            .map_or(reached, |current| current.max(reached)),
                    );

                    let expected = (reached as usize)
                        .saturating_sub(usize::from(control_seen))
                        .min(ctx.live_workers.load(Ordering::Acquire));
                    ctx.burst_tracker
                        .wait_for_deliveries(expected, max_wait, tail_wait)
                        .await;
                } else {
                    stats.errors += 1;
                }
            }
            Err(ExchangeError::Timeout) => {
                stats.timeouts += 1;
                drop(burst_guard);
                break;
            }
            Err(ExchangeError::Io) => {
                stats.errors += 1;
                drop(burst_guard);
                break;
            }
        }

        drop(burst_guard);
        if TRACE {
            let elapsed = (now_ns(ctx.epoch) - send_ns) / 1000;
            eprintln!("STALL burst {} {burst_id} {elapsed}", stall::now());
        }

        next_burst += ctx.interval;
    }

    measure_senders_guard.arrive();
    Ok((conn, stats))
}

async fn churn_once(
    address: SocketAddr,
    name: String,
    echo_request: Arc<[u8]>,
    echo_response: Arc<[u8]>,
) -> Result<u64, ExchangeError> {
    let started = Instant::now();
    let work = async {
        let mut conn = MixedConnection::connect(address)
            .await
            .map_err(|_| ExchangeError::Io)?;
        let mut line = Vec::with_capacity(echo_response.len() + 32);
        conn.expect_reply_skip_pushes(b"READY\r\n", &mut line)
            .await
            .map_err(|_| ExchangeError::Io)?;

        let name_cmd = format!("NAME {name}\r\n");
        let name_reply = format!("OK name={name}\r\n");
        conn.writer
            .write_all(name_cmd.as_bytes())
            .await
            .map_err(|_| ExchangeError::Io)?;
        conn.expect_reply_skip_pushes(name_reply.as_bytes(), &mut line)
            .await
            .map_err(|_| ExchangeError::Io)?;

        conn.writer
            .write_all(&echo_request)
            .await
            .map_err(|_| ExchangeError::Io)?;
        conn.expect_reply_skip_pushes(&echo_response, &mut line)
            .await
            .map_err(|_| ExchangeError::Io)?;
        Ok(started.elapsed().as_nanos() as u64)
    };
    match timeout(IO_TIMEOUT, work).await {
        Ok(result) => result,
        Err(_) => Err(ExchangeError::Timeout),
    }
}

struct ChurnContext {
    address: SocketAddr,
    rate: f64,
    warmup_end: Option<Instant>,
    duration: Duration,
    echo_request: Arc<[u8]>,
    echo_response: Arc<[u8]>,
    warmup_drained: Arc<CountDown>,
    start_rx: watch::Receiver<Option<Instant>>,
}

async fn run_churn_phase(
    ctx: &ChurnContext,
    start: Instant,
    end: Instant,
    prefix: &str,
    record: bool,
) -> ChurnStats {
    let period = Duration::from_secs_f64(1.0 / ctx.rate);
    let mut ticker = interval_at(start.into(), period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let limit = Arc::new(Semaphore::new(256));
    let mut inflight = JoinSet::new();
    let mut stats = ChurnStats::default();
    let mut seq = 0u64;

    loop {
        while let Some(finished) = inflight.try_join_next() {
            if record {
                record_churn_result(&mut stats, finished);
            }
        }

        tokio::select! {
            biased;
            () = sleep_until(end.into()) => break,
            _ = ticker.tick() => {}
        }

        if Instant::now() >= end {
            break;
        }

        let permit = tokio::select! {
            biased;
            () = sleep_until(end.into()) => break,
            permit = limit.clone().acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => break,
            }
        };

        let name = format!("{prefix}{seq}");
        seq += 1;
        let address = ctx.address;
        let echo_request = ctx.echo_request.clone();
        let echo_response = ctx.echo_response.clone();
        inflight.spawn(async move {
            let _permit = permit;
            churn_once(address, name, echo_request, echo_response).await
        });
    }

    while let Some(finished) = inflight.join_next().await {
        if record {
            record_churn_result(&mut stats, finished);
        }
    }

    stats
}

fn record_churn_result(
    stats: &mut ChurnStats,
    finished: Result<Result<u64, ExchangeError>, tokio::task::JoinError>,
) {
    match finished {
        Ok(Ok(latency_ns)) => stats.samples.push(latency_ns),
        Ok(Err(ExchangeError::Timeout)) => stats.timeouts += 1,
        Ok(Err(ExchangeError::Io)) | Err(_) => stats.errors += 1,
    }
}

async fn run_churn(mut ctx: ChurnContext) -> ChurnStats {
    let mut warmup_drained_guard = CountDownGuard::new(ctx.warmup_drained.clone());
    if let Some(warmup_end) = ctx.warmup_end {
        let _ = run_churn_phase(&ctx, Instant::now(), warmup_end, "cw_", false).await;
    }

    warmup_drained_guard.arrive();
    if ctx.start_rx.changed().await.is_err() {
        return ChurnStats::default();
    }

    let Some(started) = *ctx.start_rx.borrow() else {
        return ChurnStats::default();
    };

    run_churn_phase(&ctx, started, started + ctx.duration, "cm_", true).await
}

fn latency_summary(mut samples: Vec<u64>, errors: u64, timeouts: u64) -> serde_json::Value {
    if samples.is_empty() {
        return json!({
            "count": 0,
            "p50_us": null,
            "p99_us": null,
            "p999_us": null,
            "max_us": null,
            "errors": errors,
            "timeouts": timeouts,
        });
    }

    samples.sort_unstable();
    let max_us = *samples.last().unwrap() as f64 / 1000.0;
    json!({
        "count": samples.len(),
        "p50_us": percentile(&samples, 0.50),
        "p99_us": percentile(&samples, 0.99),
        "p999_us": percentile(&samples, 0.999),
        "max_us": max_us,
        "errors": errors,
        "timeouts": timeouts,
    })
}

async fn open_named_workers(addr: SocketAddr, count: usize) -> BenchResult<Vec<MixedConnection>> {
    let limit = Arc::new(Semaphore::new(64));
    let mut tasks = Vec::with_capacity(count);
    for index in 0..count {
        let permit = limit.clone().acquire_owned().await?;
        tasks.push(tokio::spawn(async move {
            let _permit = permit;
            MixedConnection::open_named(addr, &format!("w_{index}")).await
        }));
    }

    let mut connected = Vec::with_capacity(count);
    for task in tasks {
        connected.push(task.await??);
    }

    Ok(connected)
}

async fn mixed<const TRACE: bool>(options: MixedOptions) -> BenchResult<()> {
    let worker_conns = open_named_workers(options.address, options.connections).await?;
    let control_conn = if options.broadcast_seconds > 0.0 {
        Some(MixedConnection::open_named(options.address, "ctrl_0").await?)
    } else {
        None
    };

    let has_control = control_conn.is_some();
    let has_churn = options.churn_rate > 0.0;
    let sender_participants = options.connections + usize::from(has_control);
    let warmup_participants = sender_participants + usize::from(has_churn);

    let echo_body = "x".repeat(options.payload);
    let echo_request: Arc<[u8]> = format!("ECHO {echo_body}\r\n").into_bytes().into();
    let echo_response: Arc<[u8]> = format!("OK echo={echo_body}\r\n").into_bytes().into();
    let epoch = Instant::now();
    let warmup_end = (options.warmup_seconds > 0)
        .then(|| Instant::now() + Duration::from_secs(options.warmup_seconds));
    let duration = Duration::from_secs(options.seconds);
    let burst_tracker = Arc::new(BurstTracker::new());
    let live_workers = Arc::new(AtomicUsize::new(options.connections));
    let warmup_failed = Arc::new(AtomicBool::new(false));
    let warmup_senders_done = Arc::new(CountDown::new(sender_participants));
    let warmup_drained = Arc::new(CountDown::new(warmup_participants));
    let measure_senders_done = Arc::new(CountDown::new(sender_participants));
    let (start_tx, start_rx) = watch::channel(None::<Instant>);

    let mut worker_tasks = Vec::with_capacity(options.connections);
    for (index, conn) in worker_conns.into_iter().enumerate() {
        let ctx = WorkerContext {
            index,
            total_connections: options.connections,
            is_remote: is_remote_worker(index, options.connections, options.remote_connections),
            payload: options.payload,
            warmup_end,
            duration,
            epoch,
            echo_request: echo_request.clone(),
            echo_response: echo_response.clone(),
            burst_tracker: burst_tracker.clone(),
            live_workers: live_workers.clone(),
            warmup_failed: warmup_failed.clone(),
            warmup_senders_done: warmup_senders_done.clone(),
            warmup_drained: warmup_drained.clone(),
            start_rx: start_rx.clone(),
            measure_senders_done: measure_senders_done.clone(),
        };
        worker_tasks.push(tokio::spawn(run_mixed_worker::<TRACE>(conn, ctx)));
    }

    let control_task = control_conn.map(|conn| {
        let ctx = ControlContext {
            mode: options.broadcast_mode,
            interval: Duration::from_secs_f64(options.broadcast_seconds),
            payload: options.payload,
            warmup_end,
            duration,
            epoch,
            burst_tracker: burst_tracker.clone(),
            live_workers: live_workers.clone(),
            warmup_failed: warmup_failed.clone(),
            warmup_senders_done: warmup_senders_done.clone(),
            warmup_drained: warmup_drained.clone(),
            start_rx: start_rx.clone(),
            measure_senders_done: measure_senders_done.clone(),
        };
        tokio::spawn(run_broadcast_control::<TRACE>(conn, ctx))
    });

    let churn_task = has_churn.then(|| {
        let ctx = ChurnContext {
            address: options.address,
            rate: options.churn_rate,
            warmup_end,
            duration,
            echo_request: echo_request.clone(),
            echo_response: echo_response.clone(),
            warmup_drained: warmup_drained.clone(),
            start_rx: start_rx.clone(),
        };
        tokio::spawn(run_churn(ctx))
    });

    timeout(
        Duration::from_secs(options.warmup_seconds + 30),
        warmup_drained.wait(),
    )
    .await?;
    if warmup_failed.load(Ordering::Acquire) {
        drop(start_tx);
        return Err(io::Error::other("mixed warmup failed").into());
    }

    let client_cpu_before = cpu_seconds(std::process::id());
    let server_cpu_before = cpu_seconds(options.pid);
    let scheduler_before = SchedulerSnapshot::take();
    let window_start_unix = unix_seconds();
    let started = Instant::now();
    start_tx.send(Some(started))?;

    let mut held_connections = Vec::with_capacity(sender_participants);
    let mut per_connection = Vec::with_capacity(options.connections);
    let mut local_samples = Vec::new();
    let mut local_errors = 0u64;
    let mut local_timeouts = 0u64;
    let mut local_during_burst_samples = Vec::new();
    let mut local_during_burst_errors = 0u64;
    let mut local_during_burst_timeouts = 0u64;
    let mut remote_samples = Vec::new();
    let mut remote_sent_ok = 0u64;
    let mut remote_errors = 0u64;
    let mut remote_timeouts = 0u64;
    let mut broadcast_samples = Vec::new();
    let mut broadcast_worker_errors = 0u64;
    let mut slow_deliveries = Vec::new();

    for task in worker_tasks {
        let (conn, stats) = task.await??;
        held_connections.push(conn);
        per_connection.push(stats.completed_requests);
        local_samples.extend(stats.local_samples);
        local_errors += stats.local_errors;
        local_timeouts += stats.local_timeouts;
        local_during_burst_samples.extend(stats.local_during_burst_samples);
        local_during_burst_errors += stats.local_during_burst_errors;
        local_during_burst_timeouts += stats.local_during_burst_timeouts;
        remote_samples.extend(stats.remote_samples);
        remote_sent_ok += stats.remote_sent_ok;
        remote_errors += stats.remote_errors;
        remote_timeouts += stats.remote_timeouts;

        if TRACE {
            // The single control connection serializes broadcasts. Each worker's
            // FIFO receives them in order. Reject incomplete rounds in analysis.
            for (index, ns) in stats.broadcast_samples.iter().enumerate() {
                if *ns >= 25_000_000 {
                    slow_deliveries.push((index + 1, per_connection.len() - 1, ns / 1000));
                }
            }
        }

        broadcast_samples.extend(stats.broadcast_samples);
        broadcast_worker_errors += stats.broadcast_errors;
    }

    let control_stats = match control_task {
        Some(task) => {
            let (conn, stats) = task.await??;
            held_connections.push(conn);
            stats
        }
        None => BroadcastControlStats::default(),
    };

    let churn_stats = match churn_task {
        Some(task) => task.await?,
        None => ChurnStats::default(),
    };

    let elapsed = started.elapsed().as_secs_f64();
    let window_end_unix = unix_seconds();
    let client_scheduler = SchedulerSnapshot::take()
        .zip(scheduler_before)
        .map(|(after, before)| after.since(&before));
    let server_cpu = cpu_seconds(options.pid) - server_cpu_before;
    let client_cpu = cpu_seconds(std::process::id()) - client_cpu_before;
    let server_rss = rss_mib(options.pid);
    let client_rss = rss_mib(std::process::id());
    drop(held_connections);

    let mut remote_json = latency_summary(remote_samples, remote_errors, remote_timeouts);
    remote_json["sent_ok"] = json!(remote_sent_ok);

    if TRACE {
        for (burst, index, us) in slow_deliveries {
            eprintln!("STALL delivery {burst} {index} {us}");
        }
    }

    let broadcast_errors = broadcast_worker_errors + control_stats.errors + control_stats.refused;
    let mut broadcast_json =
        latency_summary(broadcast_samples, broadcast_errors, control_stats.timeouts);
    broadcast_json["bursts"] = json!(control_stats.bursts);
    broadcast_json["reached"] = json!(control_stats.reached);
    broadcast_json["refused"] = json!(control_stats.refused);
    broadcast_json["min_reached"] = json!(control_stats.min_reached);
    broadcast_json["max_reached"] = json!(control_stats.max_reached);

    println!(
        "{}",
        json!({
            "kind": "mixed",
            "label": options.label,
            "config": {
                "address": options.address.to_string(),
                "connections": options.connections,
                "local_connections": options.local_connections,
                "remote_connections": options.remote_connections,
                "seconds": options.seconds,
                "warmup_seconds": options.warmup_seconds,
                "payload_bytes": options.payload,
                "remote_percent": options.remote_percent,
                "broadcast_seconds": options.broadcast_seconds,
                "broadcast_mode": options.broadcast_mode.as_str(),
                "churn_rate": options.churn_rate,
                "client_threads": options.client_threads,
            },
            "seconds": elapsed,
            "local": latency_summary(local_samples, local_errors, local_timeouts),
            "remote": remote_json,
            "broadcast": broadcast_json,
            "local_during_burst": latency_summary(
                local_during_burst_samples,
                local_during_burst_errors,
                local_during_burst_timeouts,
            ),
            "churn": latency_summary(churn_stats.samples, churn_stats.errors, churn_stats.timeouts),
            "per_connection_requests": fairness(per_connection),
            "server_cpu_cores": server_cpu / elapsed,
            "client_cpu_cores": client_cpu / elapsed,
            "server_rss_mib": server_rss,
            "client_rss_mib": client_rss,
            "window_start_unix": window_start_unix,
            "window_end_unix": window_end_unix,
            "client_scheduler": client_scheduler,
        })
    );
    Ok(())
}

/// The current time in seconds since the Unix epoch, to line the measurement window up with
/// the server's `METRICS` lines.
fn unix_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

/// The positive integer in the variable `name`, or `None` if it is not set.
fn env_positive<T: FromStr + PartialEq + From<u8>>(name: &str) -> BenchResult<Option<T>> {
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

/// Whether `RT_METRICS=1` asks for the scheduler counters of the client's runtime.
fn metrics_requested() -> bool {
    env::var("RT_METRICS").is_ok_and(|value| value == "1")
}

/// Scheduler counters of the client's own runtime, to tell its queueing apart from the
/// server's. Only a build with `--cfg tokio_unstable` run with `RT_METRICS=1` has them.
#[cfg(tokio_unstable)]
struct SchedulerSnapshot {
    overflow: u64,
    steal: u64,
    polls: u64,
    latencies: ScheduleLatencies,
}

#[cfg(tokio_unstable)]
impl SchedulerSnapshot {
    /// The counters so far, or `None` without `RT_METRICS=1`.
    fn take() -> Option<Self> {
        if !metrics_requested() {
            return None;
        }

        let metrics = tokio::runtime::Handle::current().metrics();
        let mut snapshot = Self {
            overflow: 0,
            steal: 0,
            polls: 0,
            latencies: ScheduleLatencies::take(&metrics),
        };
        for worker in 0..metrics.num_workers() {
            snapshot.overflow += metrics.worker_overflow_count(worker);
            snapshot.steal += metrics.worker_steal_count(worker);
            snapshot.polls += metrics.worker_poll_count(worker);
        }

        Some(snapshot)
    }

    /// The counters since `before`, as the `client_scheduler` field of the result.
    fn since(&self, before: &Self) -> serde_json::Value {
        json!({
            "overflow": self.overflow - before.overflow, "steal": self.steal - before.steal,
            "polls": self.polls - before.polls,
            "schedule_latency_us": self.latencies.since(&before.latencies),
        })
    }
}

/// Without `--cfg tokio_unstable` there are no scheduler counters, and `client_scheduler` is
/// `null`.
#[cfg(not(tokio_unstable))]
enum SchedulerSnapshot {}

#[cfg(not(tokio_unstable))]
impl SchedulerSnapshot {
    fn take() -> Option<Self> {
        None
    }

    fn since(&self, _before: &Self) -> serde_json::Value {
        match *self {}
    }
}

/// How long the woken tasks of the client's runtime waited to be polled: the counts of the
/// buckets of the runtime's schedule latency histogram, all workers summed.
#[cfg(all(tokio_unstable, feature = "schedule-latency"))]
struct ScheduleLatencies {
    counts: Vec<u64>,
    /// The upper bound of each bucket, in nanoseconds.
    bounds_ns: Vec<u128>,
}

#[cfg(all(tokio_unstable, feature = "schedule-latency"))]
impl ScheduleLatencies {
    fn take(metrics: &tokio::runtime::RuntimeMetrics) -> Self {
        let buckets = metrics.schedule_latency_histogram_num_buckets();
        let mut counts = vec![0; buckets];
        for worker in 0..metrics.num_workers() {
            for (bucket, count) in counts.iter_mut().enumerate() {
                *count += metrics.schedule_latency_histogram_bucket_count(worker, bucket);
            }
        }

        let bounds_ns = (0..buckets)
            .map(|bucket| {
                metrics
                    .schedule_latency_histogram_bucket_range(bucket)
                    .end
                    .as_nanos()
            })
            .collect();
        Self { counts, bounds_ns }
    }

    /// The p50, p90, p99 and p99.9 since `before`, each as the upper bound, in microseconds, of
    /// the bucket that holds it, or `null` for the last bucket, which has no upper bound.
    fn since(&self, before: &Self) -> serde_json::Value {
        let counts: Vec<u64> = self
            .counts
            .iter()
            .zip(&before.counts)
            .map(|(after, before)| after - before)
            .collect();
        let quantile_us = |percent| self.quantile_us(&counts, percent);
        json!({
            "p50": quantile_us(0.50), "p90": quantile_us(0.90), "p99": quantile_us(0.99),
            "p999": quantile_us(0.999),
        })
    }

    /// The upper bound, in microseconds, of the bucket of `counts` that holds the `percent`
    /// quantile: 0 if there are no counts, `None` if it is the last bucket.
    fn quantile_us(&self, counts: &[u64], percent: f64) -> Option<f64> {
        let target = (counts.iter().sum::<u64>() as f64 * percent).ceil() as u64;
        let last = self.bounds_ns.len().saturating_sub(1);
        let mut seen = 0;
        for (bucket, (count, bound)) in counts.iter().zip(&self.bounds_ns).enumerate() {
            seen += count;
            if seen >= target.max(1) {
                return (bucket < last).then(|| *bound as f64 / 1000.0);
            }
        }

        Some(0.0)
    }
}

/// Without the `schedule-latency` feature the runtime records no schedule latencies, and
/// `schedule_latency_us` is `null`.
#[cfg(all(tokio_unstable, not(feature = "schedule-latency")))]
struct ScheduleLatencies;

#[cfg(all(tokio_unstable, not(feature = "schedule-latency")))]
impl ScheduleLatencies {
    fn take(_metrics: &tokio::runtime::RuntimeMetrics) -> Self {
        Self
    }

    fn since(&self, _before: &Self) -> serde_json::Value {
        serde_json::Value::Null
    }
}

/// Builds a runtime with I/O, timers and the `RT_*` settings.
fn build_runtime(builder: &mut Builder) -> BenchResult<Runtime> {
    builder.enable_all();
    if let Some(interval) = env_positive("RT_EVENT_INTERVAL")? {
        builder.event_interval(interval);
    }

    if let Some(interval) = env_positive("RT_GLOBAL_QUEUE_INTERVAL")? {
        builder.global_queue_interval(interval);
    }

    if let Some(events) = env_positive("RT_MAX_IO_EVENTS")? {
        builder.max_io_events_per_tick(events);
    }

    if let Some(events) = env_positive("RT_MAX_IO_EVENTS_BUSY")? {
        builder.max_io_events_per_busy_tick(events);
    }

    if metrics_requested() {
        if cfg!(not(tokio_unstable)) {
            return Err("RT_METRICS needs --cfg tokio_unstable".into());
        }

        #[cfg(all(tokio_unstable, feature = "schedule-latency"))]
        record_schedule_latency(builder);
    }

    Ok(builder.build()?)
}

/// Records how long woken tasks wait to be polled, in logarithmic buckets from 1 µs to 200 ms
/// with at most 10% error.
#[cfg(all(tokio_unstable, feature = "schedule-latency"))]
fn record_schedule_latency(builder: &mut Builder) {
    let buckets = tokio::runtime::LogHistogram::builder()
        .min_value(Duration::from_micros(1))
        .max_value(Duration::from_millis(200))
        .max_error(0.1);
    builder
        .enable_metrics_schedule_latency_histogram()
        .metrics_schedule_latency_histogram_configuration(
            tokio::runtime::HistogramConfiguration::log(buckets),
        );
}

fn main() -> BenchResult<()> {
    let threads = env::var("BENCH_THREADS")
        .unwrap_or_else(|_| "8".into())
        .parse()?;
    build_runtime(Builder::new_multi_thread().worker_threads(threads))?.block_on(run(threads))
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn relay_payload_round_trip() {
        let mut buf = Vec::new();
        format_relay_request(&mut buf, 7, 1, 0x1a2b_3c4d, 32);
        let text = std::str::from_utf8(&buf).unwrap();
        assert!(text.starts_with("RELAY w_7 r1_1a2b3c4d:"));
        assert!(text.ends_with("\r\n"));
        let payload = text
            .strip_prefix("RELAY w_7 ")
            .unwrap()
            .strip_suffix("\r\n")
            .unwrap();
        assert_eq!(payload.len(), 32);

        let delivered = format!("RELAY {payload}\r\n");
        assert_eq!(
            parse_relay_push(delivered.as_bytes()),
            Some((1, 0x1a2b_3c4d))
        );

        format_relay_request(&mut buf, 0, 0, 42, 4);
        let short_payload = std::str::from_utf8(&buf)
            .unwrap()
            .strip_prefix("RELAY w_0 ")
            .unwrap();
        let delivered_short = format!("RELAY {short_payload}");
        assert_eq!(parse_relay_push(delivered_short.as_bytes()), Some((0, 42)));

        assert_eq!(parse_relay_push(b"RELAY r2_10\r\n"), None);
        assert_eq!(parse_relay_push(b"OK relay\r\n"), None);
    }

    #[test]
    fn broadcast_payload_and_reply_parsing() {
        let mut buf = Vec::new();
        format_broadcast_request(&mut buf, BroadcastMode::Snapshot, 5, 1, 0xdead_beef, 32);
        let text = std::str::from_utf8(&buf).unwrap();
        let payload = text
            .strip_prefix("BROADCAST snapshot ")
            .unwrap()
            .strip_suffix("\r\n")
            .unwrap();
        assert_eq!(payload.len(), 32);

        let delivered = format!("BROADCAST {payload}\r\n");
        assert_eq!(
            parse_broadcast_push(delivered.as_bytes()),
            Some((1, 5, 0xdead_beef))
        );
        assert_eq!(
            parse_broadcast_reply(b"OK broadcast reached=201 refused=3\r\n"),
            Some((201, 3))
        );
        assert_eq!(parse_broadcast_reply(b"ERR usage\r\n"), None);
    }

    #[test]
    fn remote_partition_and_peer_selection() {
        let remote_count = remote_connection_count(200, 10.0).unwrap();
        assert_eq!(remote_count, 20);

        let assigned = (0..200)
            .filter(|&index| is_remote_worker(index, 200, remote_count))
            .count();
        assert_eq!(assigned, 20);
        assert_eq!(remote_connection_count(1, 0.0).unwrap(), 0);
        assert!(remote_connection_count(1, 10.0).is_err());

        for sender in 0..5 {
            let mut visited = Vec::new();
            for step in 0..4 {
                let peer = peer_index(sender, 5, step);
                assert_ne!(peer, sender);
                visited.push(peer);
            }

            visited.sort_unstable();
            visited.dedup();
            assert_eq!(visited.len(), 4);
        }
    }

    #[test]
    fn latency_summary_handles_empty_and_non_empty() {
        let empty = latency_summary(Vec::new(), 2, 1);
        assert_eq!(empty["count"], 0);
        assert!(empty["p50_us"].is_null());
        assert!(empty["max_us"].is_null());
        assert_eq!(empty["errors"], 2);
        assert_eq!(empty["timeouts"], 1);

        let populated = latency_summary(vec![3_000, 1_000, 2_000, 10_000], 0, 0);
        assert_eq!(populated["count"], 4);
        assert_eq!(populated["p50_us"], 2.0);
        assert_eq!(populated["p99_us"], 10.0);
        assert_eq!(populated["p999_us"], 10.0);
        assert_eq!(populated["max_us"], 10.0);
    }

    #[test]
    fn burst_overlap_detection() {
        assert!(!BurstTracker::overlapped(0, 0));
        assert!(!BurstTracker::overlapped(2, 2));
        assert!(BurstTracker::overlapped(1, 1));
        assert!(BurstTracker::overlapped(0, 1));
        assert!(BurstTracker::overlapped(1, 2));
        assert!(BurstTracker::overlapped(0, 2));
    }

    #[tokio::test]
    async fn line_reader_handles_split_and_coalesced_lines() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let writer_task = tokio::spawn(async move {
            let (mut server, _) = listener.accept().await.unwrap();
            server.write_all(b"RELAY r1_10\r\nOK ec").await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
            server
                .write_all(b"ho=hi\r\nBROADCAST b1_1_20\r\n")
                .await
                .unwrap();
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let (read_half, _write_half) = stream.into_split();
        let mut reader = LineReader::new(read_half);
        let mut line = Vec::new();

        assert!(reader.read_line(&mut line).await.unwrap());
        assert_eq!(line, b"RELAY r1_10\r\n");
        assert!(reader.read_line(&mut line).await.unwrap());
        assert_eq!(line, b"OK echo=hi\r\n");
        assert!(reader.read_line(&mut line).await.unwrap());
        assert_eq!(line, b"BROADCAST b1_1_20\r\n");
        assert!(!reader.read_line(&mut line).await.unwrap());
        writer_task.await.unwrap();
    }
}
