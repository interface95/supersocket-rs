//! One load generator for the Rust and C# session/command/middleware benchmarks.
//! See tools/bench/README.md for the wire contract, the fields of the result and measurement
//! limitations.
//!
//! ```sh
//! pipeline run <address> <connections> <seconds> <payload> <depth> <server pid> <label>
//! pipeline idle <address> <connections> <server pid> <label>
//! ```
//!
//! `BENCH_THREADS` sets the number of worker threads (default 8) and `BENCH_WARMUP_SECONDS` the
//! warmup (default 5). `RT_EVENT_INTERVAL`, `RT_GLOBAL_QUEUE_INTERVAL`, `RT_MAX_IO_EVENTS` and
//! `RT_MAX_IO_EVENTS_BUSY` tune the client's Tokio runtime like the server's in
//! `examples/bench_pipeline`. In a build with `RUSTFLAGS="--cfg tokio_unstable"`, `RT_METRICS=1`
//! adds the client runtime's own scheduler counters to the result as `client_scheduler`, to tell
//! its queueing apart from the server's. The `schedule-latency` feature adds how long the
//! client's woken tasks waited to be polled.

use std::{
    env, fs, io,
    net::SocketAddr,
    process::Command,
    str::FromStr,
    sync::{Arc, OnceLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpStream, tcp::OwnedReadHalf, tcp::OwnedWriteHalf},
    runtime::{Builder, Runtime},
    sync::{Barrier, Semaphore, watch},
    time::timeout,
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

async fn run() -> BenchResult<()> {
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
        _ => Err(io::Error::other(
            "usage: pipeline run <address> <connections> <seconds> <payload> <depth> <server pid> <label>\n       pipeline idle <address> <connections> <server pid> <label>"
        ).into()),
    }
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
    build_runtime(Builder::new_multi_thread().worker_threads(threads))?.block_on(run())
}
