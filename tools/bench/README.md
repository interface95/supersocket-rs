# Benchmark tool

The load generator behind the performance numbers in the top-level README. It talks the line
protocol, so the same tool measures `examples/bench_echo` and SuperSocket's `BenchEcho` sample.

```sh
# The server; BENCH_PORT picks the port (default 4040).
cargo run --release -p supersocket --example bench_echo &

# Throughput and latency: 100 connections, 10 seconds, 32-byte lines, 1 request in flight each.
cargo run --release -p supersocket-bench -- pingpong 127.0.0.1:4040 100 10 32 1 <server pid> rust

# Memory: 10,000 idle connections.
cargo run --release -p supersocket-bench -- idle 127.0.0.1:4040 10000 <server pid> rust
```

`pingpong` prints a `RESULT` line with the requests per second, the p50, p99, p99.9 and maximum
latency in microseconds, how many cores the server used, how many requests it handled per CPU
second and its memory. `idle` prints an `IDLE` line with the server's memory per connection.
`summarize.py` turns the lines of several rounds into Markdown tables.

For comparable numbers, pin the server and the tool to separate cores (`taskset` on Linux), run
each scenario several times and raise the open file limit (`ulimit -n 100000`) before the idle
measurement. The server's CPU time is read from `/proc` on Linux and from `ps` elsewhere.

`BENCH_WARMUP_SECONDS` runs the same load before the measured window. `BENCH_CLIENT=percore` gives
`pingpong` one runtime per thread and keeps the threads awake, so that a fast server is not limited
by a client whose workers have to be woken; give each of its `BENCH_THREADS` a CPU of its own.

`paced` measures latency at a fixed rate instead of at saturation. Requests are sent when they are
due, whether or not earlier replies arrived, and latency counts from that time:

```sh
# 1,000 connections, 10 seconds, 32-byte lines, 100,000 requests per second in total.
BENCH_THREADS=8 taskset -c 8-15 target/release/supersocket-bench \
  paced 127.0.0.1:4040 1000 10 32 100000 <server pid> rust
```

The doc comment of `src/main.rs` describes its `PACED` line. `raw_echo` serves the same line protocol
on plain `tokio::net` or, with `BENCH_RUNTIME=threads`, on `std::net` with a thread per connection.

[`compare/`](compare/README.md) runs all of this against SuperSocket, HPSocket.Net, Kestrel and plain
sockets of .NET and Rust.

## Session + command + middleware comparison

`examples/bench_pipeline` and `dotnet/Program.cs` implement the same application using their
framework's actual session lifecycle, connection middleware, command dispatcher and command
filters. This is a separate benchmark from the simple echo numbers above. The initial comparison
left the library and `session_server` teaching example unchanged; the subsequently measured
parsing and vectored-reply optimizations are now applied. Historical results retain their original
source hashes; see the isolated optimization experiments below for their archived baseline.

The common line protocol is:

| Step | Request | Response |
|---|---|---|
| Session connected | — | `READY` |
| Command filter rejects an unnamed session | `ECHO hello` | `ERR set NAME first` |
| Set connection-local state | `NAME bench` | `OK name=bench` |
| Timed command, with before/after filters | `ECHO <32-byte body>` | `OK echo=<32-byte body>` |
| Verify after-filter execution | `STATS` | `OK count=<successful ECHO count>` |
| Inspect independent session state | `WHOAMI` | `OK name=bench` |
| Graceful close | `QUIT` | `BYE`, then EOF |

Every line ends in CRLF. Names contain 1–32 ASCII letters, digits or underscores. A short lock
protects each session's name; an atomic counter records successful ECHO commands. An atomic
admission counter in the connection middleware limits active sessions and releases slots when
they disconnect. NAME is a display-name operation, not authentication. Per-request logging is
disabled in both servers. The before-filter also rejects empty/control-character ECHO bodies.

Both servers explicitly use a 4096-byte maximum package, 4096-byte requested kernel send/receive
buffers, TCP_NODELAY, backlog 1024, serial command execution, a 30-second command timeout and
a 5-second send timeout. OS-adjusted buffer sizes and the frameworks' internal buffering can
still differ. Rust additionally has a 2-second close timeout; SuperSocket 2.1 has no equivalent
global setting. The C# middleware rejects before its sending loop starts, so an over-limit
connection observes EOF; Rust sends `ERR server busy`. These rejection/closing paths are
validated but are outside the timed workload.

### Build and run

Install Rust and the .NET SDK pinned in `dotnet/global.json`, then from the repository root:

```sh
cargo build --release --locked -p supersocket --example bench_pipeline
cargo build --release --locked -p supersocket-bench --bin pipeline
(cd tools/bench/dotnet && dotnet restore --locked-mode && dotnet build -c Release --no-restore)

# Full wire-contract check only, including two-session isolation, rejection and slot release.
python3 tools/bench/run_pipeline.py --validate-only --output /tmp/pipeline-validation

# Three alternating rounds, with a fresh server and sustained warmup for every sample.
# Use a new output directory each time; existing evidence is never overwritten.
python3 tools/bench/run_pipeline.py \
  --rounds 3 --warmup 15 --seconds 10 --threads 8 \
  --output tools/bench/results/my-pipeline-run
```

The runner raises the inherited file descriptor limit to support 10,000 connections. It stops
only the child servers it starts. Both Rust processes use `--threads` Tokio workers; the C#
process uses the same `DOTNET_PROCESSOR_COUNT`, with server GC and application runtime async
enabled. This is not a CPU quota or a guarantee of identical thread counts. Released SuperSocket
NuGet dependencies are pinned to 2.1.0 and are not rebuilt with runtime async.

`pipeline` can also be run directly against either server:

```sh
BENCH_THREADS=8 BENCH_WARMUP_SECONDS=15 target/release/pipeline \
  run 127.0.0.1:4040 100 10 32 1 <server-pid> <label>
target/release/pipeline idle 127.0.0.1:4040 10000 <server-pid> <label>
```

`run` prints its result as one JSON line. Besides the throughput, CPU, memory and latency fields
that the report uses, it has the sampled latency's `mean_us`, `p10_us`, `p25_us`, `p75_us`,
`p90_us` and `p95_us`; `latency_histogram_250us_doubling`, ten counts of the samples below
250 µs, below 500 µs, below 1 ms and so on up to 64 ms, the last one for everything slower;
`per_connection_requests`, the minimum, p1, p10, p50, p90, p99, maximum and coefficient of
variation (`cv`) of the requests each connection completed, which tells whether all connections
were served alike; `window_start_unix` and `window_end_unix`, the measurement window in Unix
seconds; and `client_scheduler`, which is `null` unless [scheduler metrics](#scheduler-metrics)
are on.

### Measurement and interpretation

- The client establishes and names every session before warmup. After all warmup requests
  drain, a barrier and shared start signal establish the measurement interval. Throughput
  counts every completed request and includes the final in-flight batches in elapsed time.
- Every response is compared byte-for-byte. After CPU/RSS snapshots, STATS checks the exact
  warmup-plus-measurement count on every session, proving that the after-filter executed.
- Latency is sampled every 16 batches, with different offsets for different connections.
  At depth 16, latency is the RTT of the entire batch, not one request. This is a closed-loop
  workload; its percentiles do not describe overload under a fixed external arrival rate.
- Server and client CPU consumption are both reported. Connections remain open until the
  memory snapshot completes. No forced GC is applied to either implementation.
- Idle memory uses a fresh process, measures RSS before opening the named sessions, waits
  five seconds, then measures RSS again. Each reading is the median of five samples. All
  sessions must subsequently answer STATS=0 and WHOAMI=bench. The RSS delta includes JIT,
  runtime pools and initialization; it is not the size of a session object alone.
- The report shows medians and full min–max throughput ranges across rounds. Its p99 column
  is the median of per-round p99 values, not a percentile of a pooled distribution.
- On macOS the two processes share the host without CPU affinity. Treat the numbers as
  complete-path throughput on that host, not isolated maximum server capacity. Check client
  thread-count and warmup sensitivity before interpreting small differences.

The runner preserves raw JSON samples, version information, source hashes and individual server
logs alongside `report.md`. Keep results from different hosts separate from the README's earlier
Linux/Ryzen echo benchmark.

## Tuning for 10,000 active connections

For the 32-byte closed-loop ECHO workload, try a poll interval of 66 tasks and a cap of
192 I/O events per poll. On the [Linux test host](results/2026-12-21-linux-x64/report.md)
the initial six rounds reduced median p99 by 1.31% with a 0.29% throughput gain and a 1.35% lower p50.
Only three of six paired runs met all three targets. In a separate six-round repeat,
p99 fell by 0.27% but p50 rose by 3.09%. Keep the defaults as a control and measure
on your own workload before adopting this setting.

To try it on the ordinary release server, set the variables on that command alone.
The load generator also reads these variables, so exporting them changes both sides.

```sh
cargo build --release --locked -p supersocket --example bench_pipeline -p supersocket-bench --bin pipeline
BENCH_THREADS=6 RT_EVENT_INTERVAL=66 RT_MAX_IO_EVENTS=192 target/release/examples/bench_pipeline
```

To repeat the comparison, stop the standalone server and build a second server for the
local CPU. Run from the repository root on Linux with Bash 4.4+, GNU timeout, taskset,
access to /proc and a file descriptor limit of at least 10,100.

```sh
CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
  RUSTFLAGS="-C target-cpu=native" CARGO_TARGET_DIR=target/fast \
  cargo build --release --locked -p supersocket --example bench_pipeline
bash tools/bench/bench_latency.sh 66
bash tools/bench/bench_latency.sh 68
```

Each invocation starts 18 fresh servers in six rounds, rotating the default server,
the tuned release server and the tuned CPU-specific build through all six orders.
The same ordinary release client runs every sample with 4 seconds of warmup and
6 seconds of measurement. The script prints a new directory containing one JSON
result and server log per run. Each filename starts with the round and configuration.
Set `SERVER_CPUS` and `CLIENT_CPUS` to disjoint sets of six physical cores
(defaults `2-7` and `10-15`). `PORT` selects the first of 18 consecutive loopback
ports (default 8912). Choose a free range outside the host's ephemeral port range.

## Tail latency with thousands of connections

With thousands of busy connections, Tokio's default multi-thread runtime lets some of the requests
wait for milliseconds. These results come from a Ryzen 9 9950X (bare metal, Ubuntu 24.04, Linux
6.8), with the server pinned to 6 cores and `pipeline` running 16 threads on other cores, its own
runtime set to `RT_MAX_IO_EVENTS=256` and `RT_MAX_IO_EVENTS_BUSY=61`. Every connection sends a
32-byte ECHO and waits for the reply before it sends the next one (depth 1). Each case ran in 3
alternating rounds; the table shows the medians. `multi_thread` is `bench_pipeline` on Tokio's
multi-thread runtime, `percore` its `BENCH_RUNTIME=percore` mode, `raw Tokio` is `raw_server`
serving the same protocol directly on Tokio without framework features, and .NET is SuperSocket 2.1
on .NET 11.0.0. The last two columns compare requests per second with .NET and with `raw_server`
on the same runtime mode. The row with the smaller I/O batches comes from the later runs described
[below](#from-1000-to-10000-connections).

| Server | Connections | Requests/s | p50 µs | p99 µs | vs .NET | vs raw Tokio |
|---|---:|---:|---:|---:|---:|---:|
| multi_thread (default) | 100 | 1,121,884 | 87 | 153 | 1.33× | 95.2% |
| raw Tokio, multi_thread (`raw_server`) | 100 | 1,178,176 | 83 | 147 | 1.40× | 100.0% |
| percore | 100 | 1,339,749 | 73 | 125 | 1.59× | 96.9% |
| raw Tokio, percore (`raw_server`) | 100 | 1,382,896 | 70 | 124 | 1.64× | 100.0% |
| .NET SuperSocket | 100 | 842,797 | 104 | 323 | 1.00× | — |
| multi_thread | 1000 | 1,473,272 | 676 | 1,202 | 1.76× | 94.7% |
| raw Tokio, multi_thread (`raw_server`) | 1000 | 1,555,320 | 637 | 1,107 | 1.85× | 100.0% |
| percore | 1000 | 1,501,566 | 661 | 790 | 1.79× | 94.7% |
| raw Tokio, percore (`raw_server`) | 1000 | 1,586,323 | 624 | 790 | 1.89× | 100.0% |
| .NET | 1000 | 839,216 | 1,161 | 1,927 | 1.00× | — |
| multi_thread | 5000 | 1,316,612 | 835 | 14,427 | 2.14× | 91.6% |
| raw Tokio, multi_thread (`raw_server`) | 5000 | 1,436,926 | 1,198 | 8,860 | 2.33× | 100.0% |
| multi_thread, `max_io_events_per_tick` 256, `max_io_events_per_busy_tick` 61 | 5000 | 1,074,442 | 4,632 | 5,338 | 1.74× | — |
| percore (`SO_REUSEPORT`, one current-thread runtime per core) | 5000 | 1,262,659 | 3,881 | 4,678 | 2.05× | 87.6% |
| raw Tokio, percore (`raw_server`) | 5000 | 1,440,986 | 3,463 | 3,797 | 2.34× | 100.0% |
| .NET | 5000 | 616,006 | 7,824 | 13,222 | 1.00× | — |

At 5,000 connections the default runtime's latency is bimodal: as the client's
`latency_histogram_250us_doubling` shows, most requests take under a millisecond, but about 27%
wait 8–16 ms, and they set the p99. The mean, 3.8 ms, is still under half of SuperSocket's 8.1 ms.
In this closed loop the mean latency is the number of connections divided by the throughput
(5,000 / 1.32 M/s = 3.8 ms), so no setting lowers the mean without raising the throughput. The
remedies below make the waits even instead: p50 rises toward the mean, p99 falls.

The cause is how the runtime schedules a flood of ready connections. A busy worker polls the I/O
driver after every 61 tasks (`event_interval`) and takes up to 1,024 ready events
(`max_io_events_per_tick`). Each event wakes a connection's task into the worker's local queue,
which holds 256 tasks. When that queue is full, Tokio moves half of it to the global queue. A busy
worker takes a single task from the global queue only every few dozen polls, while each I/O poll
refills its local queue with newly woken tasks, so the tasks moved there wait behind thousands of
others. At 5,000 connections the server's `METRICS` lines showed about 2,500 overflows per second
and about 4,000 tasks in the global queue. An earlier build of `bench_pipeline` that recorded
Tokio's schedule latencies (Tokio's `schedule-latency` feature) put the p99 from waking a task to
polling it at 15.2 ms, about the end-to-end p99. A server written directly on Tokio (`raw_server`)
shows the same pattern, and a stronger client does not change it.

Two remedies make the waits even. Each has a price, and the
[next section](#from-1000-to-10000-connections) compares them:

- **A thread per core**: a current-thread runtime and a server on each core, all listening on the
  same port with `ListenOptions::reuse_port` (`SO_REUSEPORT`). The kernel spreads new connections
  among them, and a connection stays on the thread that accepted it. There is no global queue to
  overflow, and every core works. But each server has a session container of its own:
  `Server::sessions()`, broadcasts, session keys and `max_connections` only cover that core's
  sessions, and whatever all of them share, such as the session limit of `bench_pipeline`, must
  be shared explicitly. Nor can a core with busier connections hand work to an idle one. Linux
  spreads connections by a hash of their addresses, but macOS gives them all to one listener, so
  measure this mode on Linux.
- **Smaller I/O batches for busy workers**, with Tokio 1.54 or newer. A worker that still has
  tasks to run takes at most 61 events, so the tasks they wake fit in its local queue; the other
  events wait in the kernel until the next poll. The application stays as it is:

  ```rust
  let runtime = tokio::runtime::Builder::new_multi_thread()
      .enable_all()
      .max_io_events_per_tick(256)
      .max_io_events_per_busy_tick(61)
      .build()?;
  ```

  At saturation, though, the workers kept only about 5.4 of the 6 cores busy.

### From 1,000 to 10,000 connections

Two more runs on the same machine, within an hour and with the same method, measured the default
runtime and the two remedies at six connection counts: 3 alternating rounds again, medians, the
server on 6 cores, so its local queues hold 1,536 tasks.

p99 latency in milliseconds:

| Runtime | 1,000 | 1,500 | 2,000 | 3,000 | 5,000 | 10,000 |
|---|---:|---:|---:|---:|---:|---:|
| multi_thread (default) | 1.25 | 2.50 | 3.65 | 5.85 | 14.53 | 32.53 |
| multi_thread, smaller I/O batches | 1.01 | 1.43 | 1.81 | 2.74 | 5.34 | 13.81 |
| percore | 0.80 | 1.14 | 1.50 | 2.26 | 4.72 | 12.39 |
| .NET SuperSocket | 1.96 | 2.76 | 3.57 | 6.09 | 13.16 | 26.66 |

p99.9 latency in milliseconds:

| Runtime | 1,000 | 1,500 | 2,000 | 3,000 | 5,000 | 10,000 |
|---|---:|---:|---:|---:|---:|---:|
| multi_thread (default) | 1.89 | 3.32 | 4.55 | 7.10 | 15.71 | 34.37 |
| multi_thread, smaller I/O batches | 1.83 | 2.87 | 3.34 | 4.48 | 7.01 | 15.05 |
| percore | 1.47 | 2.42 | 3.01 | 4.59 | 6.74 | 13.39 |
| .NET SuperSocket | 2.98 | 3.99 | 5.07 | 9.88 | 17.72 | 31.29 |

Requests per second:

| Runtime | 1,000 | 1,500 | 2,000 | 3,000 | 5,000 | 10,000 |
|---|---:|---:|---:|---:|---:|---:|
| multi_thread (default) | 1,460,284 | 1,460,491 | 1,459,359 | 1,430,573 | 1,301,517 | 1,188,957 |
| multi_thread, smaller I/O batches | 1,340,149 | 1,324,211 | 1,330,105 | 1,284,910 | 1,074,442 | 803,439 |
| percore | 1,502,735 | 1,497,830 | 1,484,384 | 1,453,810 | 1,236,538 | 893,779 |
| .NET SuperSocket | 839,903 | 865,972 | 846,708 | 777,000 | 617,342 | 521,190 |

- The default runtime serves 1.7 to 2.3 times as many requests as .NET at every count, the most
  of all from 5,000 connections on, and its median stays under a millisecond. Its p99 is ahead of
  .NET's at 1,000 connections, within 10% of it from 1,500 to 3,000 and behind it beyond: by 10%
  at 5,000 connections and by 22% at 10,000. The waits have a ceiling, though. The p99.9 is ahead
  of .NET's up to 5,000 connections, and the longest sampled wait of the three rounds was 20 ms
  at 5,000 connections and 37 ms at 10,000, against 63 and 73 ms for .NET.
- A thread per core has the lowest p99 at every count, 2.2 to 2.8 times lower than .NET's. Up to
  3,000 connections it also serves the most requests; at 5,000 it serves 5% fewer than the
  default and at 10,000 25% fewer.
- Smaller I/O batches lower the p99 at every count as well, to 1.9–2.5 times below .NET's. They
  cost 8–10% of the default's throughput up to 3,000 connections, 17% at 5,000 and 32% at 10,000.

At 10,000 connections both remedies serve 25–32% fewer requests than the default, though still
1.5 to 1.7 times as many as .NET.

How saturated the server is matters as much as the number of connections. In single rounds with
5,000 connections, a server on 3 cores had a p99 of 39.3 ms on the default runtime (.NET:
23.6 ms). On 12 cores the server was no longer saturated, kept 10.3 of them busy, and the default
runtime's p99 was 4.6 ms (.NET: 9.6 ms).

### A dedicated worker pool

`ServerBuilder::worker_pool` also gives every thread a current-thread runtime of its own, but
with one server and one session container: `Server::sessions()`, session keys, broadcasts and
`max_connections` cover every connection. A later run on the same machine, with the same method
and the server on 6 cores, measured it (`BENCH_RUNTIME=dedicated`, 6 workers) next to the default
runtime, a thread per core and .NET: 3 alternating rounds of 10 seconds, medians.

p99 latency in milliseconds:

| Runtime | 1,000 | 5,000 | 10,000 |
|---|---:|---:|---:|
| multi_thread (default) | 1.22 | 14.62 | 32.81 |
| percore | 0.78 | 4.55 | 12.39 |
| dedicated worker pool | 0.75 | 4.78 | 12.62 |
| .NET SuperSocket | 1.94 | 12.87 | 26.05 |

p99.9 latency in milliseconds:

| Runtime | 1,000 | 5,000 | 10,000 |
|---|---:|---:|---:|
| multi_thread (default) | 1.77 | 16.02 | 34.49 |
| percore | 1.37 | 6.46 | 17.31 |
| dedicated worker pool | 1.54 | 6.54 | 14.12 |
| .NET SuperSocket | 2.97 | 16.21 | 32.15 |

Median latency in milliseconds:

| Runtime | 1,000 | 5,000 | 10,000 |
|---|---:|---:|---:|
| multi_thread (default) | 0.68 | 0.84 | 0.88 |
| percore | 0.66 | 3.93 | 11.23 |
| dedicated worker pool | 0.67 | 4.02 | 11.27 |
| .NET SuperSocket | 1.15 | 7.93 | 18.55 |

Requests per second:

| Runtime | 1,000 | 5,000 | 10,000 |
|---|---:|---:|---:|
| multi_thread (default) | 1,477,702 | 1,297,011 | 1,201,782 |
| percore | 1,511,012 | 1,254,988 | 884,005 |
| dedicated worker pool | 1,493,543 | 1,237,753 | 886,601 |
| .NET SuperSocket | 843,824 | 609,688 | 524,440 |

- The pool performs like a thread per core: its p99 is within about 5% of `percore`'s and its
  throughput within 1.4% at every count. The shared session container and the single accept loop
  cost nothing that this workload can show.
- Its p99 is 2.6 times lower than .NET's at 1,000 connections, 2.7 times at 5,000 and 2.1 times
  at 10,000, and it serves 1.7 to 2.0 times as many requests. The longest sampled wait of the
  three rounds was 7, 9 and 19 ms, against 10, 39 and 78 ms for .NET.
- Against the default runtime its p99 is 1.6 times lower at 1,000 connections, 3.1 times at
  5,000 and 2.6 times at 10,000. The price is the one a thread per core pays. Every connection
  waits its turn, so the median rises toward the mean: from 0.84 ms to 4.02 ms at 5,000
  connections and from 0.88 ms to 11.27 ms at 10,000. It serves 1% more requests than the
  default at 1,000 connections, 5% fewer at 5,000 and 26% fewer at 10,000.
- Each of the three Rust servers used about 9, 30 and 55 MiB of memory at the three counts,
  .NET 148, 379 and 590 MiB.

[The mixed workload](#results-with-a-dedicated-worker-pool) below measures what a thread per core
cannot do: sends to sessions on other threads, broadcasts and new connections.

### Not a remedy: `global_queue_interval(1)`

Serving the global queue first looks like a third remedy, and by its percentiles it is the best
one: at 5,000 connections `global_queue_interval(1)` brought the p99 from 14.53 ms to 4.97 ms for
1% of the throughput. But it starves connections. With this setting a worker runs the tasks in
its local queue only while the global queue is empty, and on a saturated server it never is:

| Connections | 1,000 | 1,500 | 2,000 | 3,000 | 5,000 | 10,000 |
|---|---:|---:|---:|---:|---:|---:|
| p99 in ms, median of 3 rounds | 1.86 | 8.69 | 2.30 | 3.08 | 4.97 | 12.62 |
| Longest sampled wait in ms, worst round | 7 | 24 | 1,655 | 1,652 | 7,003 | 7,009 |

In one round at 5,000 connections a tenth of the connections completed a single request in the
7-second window, while the median connection completed 2,106. At 10,000 connections at least 1%
of them completed a single request in every round. A starved connection adds hardly any samples
in this closed loop, so the percentiles hide it; `per_connection_requests` and `sampled_max_us`
in the client's result show it. At 1,500 connections, about as many as the local queues hold,
even the p99 is more than three times the default's.

### Reproduce

```sh
cargo build --release -p supersocket --example bench_pipeline
cargo build --release -p supersocket-bench --bins
ulimit -n 100000

# One of the servers on CPUs 0-5: the default runtime, the smaller I/O batches, a thread per core,
# or a dedicated worker pool.
BENCH_THREADS=6 taskset -c 0-5 target/release/examples/bench_pipeline &
# BENCH_THREADS=6 RT_MAX_IO_EVENTS=256 RT_MAX_IO_EVENTS_BUSY=61 taskset -c 0-5 target/release/examples/bench_pipeline &
# BENCH_THREADS=6 BENCH_RUNTIME=percore taskset -c 0-5 target/release/examples/bench_pipeline &
# BENCH_THREADS=6 BENCH_RUNTIME=dedicated taskset -c 0-5 target/release/examples/bench_pipeline &
server=$!

# The client with 16 threads on 16 CPUs that share no core with the server's (here CPUs n and
# n + 16 are the two threads of one core) and smaller I/O batches of its own; from 100 to 10,000
# connections.
BENCH_THREADS=16 RT_MAX_IO_EVENTS=256 RT_MAX_IO_EVENTS_BUSY=61 taskset -c 6-15,22-27 \
  target/release/pipeline run 127.0.0.1:4040 5000 10 32 1 $server default-5000
```

Run every case three times, alternating the servers, and take the medians. For the .NET rows,
start `dotnet tools/bench/dotnet/bin/Release/net11.0/PipelineBench.dll` the same way with
`DOTNET_PROCESSOR_COUNT=6`. `bench_pipeline`, `raw_server` and `pipeline` all read the Tokio
runtime settings `RT_EVENT_INTERVAL`, `RT_GLOBAL_QUEUE_INTERVAL`, `RT_MAX_IO_EVENTS` and
`RT_MAX_IO_EVENTS_BUSY` (in `BENCH_RUNTIME=dedicated`, only `RT_EVENT_INTERVAL` and
`RT_GLOBAL_QUEUE_INTERVAL` apply to the workers' runtimes; `RT_MAX_IO_EVENTS`,
`RT_MAX_IO_EVENTS_BUSY`, `RT_DISABLE_LIFO` and `RT_METRICS` are rejected, and
`BENCH_HANDOFF=enter|reregister` selects the socket hand-off); the comment at the top of
`crates/supersocket/examples/bench_pipeline.rs` describes every variable.

### Scheduler metrics

Most of Tokio's scheduler counters belong to its unstable API. Build both binaries with
`--cfg tokio_unstable`, in a target directory of their own so that the normal build stays as it
is:

```sh
export RUSTFLAGS="--cfg tokio_unstable" CARGO_TARGET_DIR=target/unstable
cargo build --release -p supersocket --example bench_pipeline
cargo build --release -p supersocket-bench --bin pipeline --features schedule-latency
```

Then run them from `target/unstable/release` with `RT_METRICS=1`; this `bench_pipeline` build
also takes `RT_DISABLE_LIFO=1` (both apply to `multithread` and `percore` modes and are rejected
in `dedicated` mode). Every 500 ms the server prints a `METRICS` line with the counters of all
its runtimes and workers added up:

| Field | Meaning |
|---|---|
| `t` | The time in Unix seconds; the client's result has its window as `window_start_unix` and `window_end_unix` |
| `global` | Tasks in the global queue now |
| `local` | Tasks in the workers' local queues now |
| `overflow` | How often a full local queue moved half of its tasks to the global queue |
| `steal` | Tasks that workers took from the queues of other workers |
| `polls` | Tasks polled |
| `busy` | Seconds that the workers spent running tasks, all of them together |
| `io_ready` | Ready events from the I/O driver |
| `remote` | Tasks woken from outside the runtime |

Except for `t`, `global` and `local`, the fields count from the start, so the difference between
two lines divided by the difference of their `t` is a rate; for `busy` it is the number of cores
that the workers kept busy. A current-thread runtime never overflows or steals.

The server does not record how long woken tasks wait to be polled. That needs Tokio's
`schedule-latency` feature, and an example cannot tell whether a feature of its dependency is on.
The end-to-end shape needs no unstable build at all: the client's
`latency_histogram_250us_doubling` shows whether the latency is bimodal.

With `RT_METRICS=1` the client adds `client_scheduler` to its result: the `overflow`, `steal` and
`polls` of its own runtime during the window, and `schedule_latency_us`. That is `null` unless the
client is built with the `schedule-latency` feature of `supersocket-bench`, which turns on Tokio's
feature of that name: then its runtime records how long woken tasks wait to be polled, and
`schedule_latency_us` has the `p50`, `p90`, `p99` and `p999` of that wait, each the upper bound of
its bucket in microseconds (the buckets grow logarithmically from 1 µs to 200 ms; a quantile in the
last bucket, which has no upper bound, is `null`). When these are high, the client delays the
requests, not the server. Recording schedule latencies reads the clock whenever a task is woken and
polled, so compare throughput only between runs with the same setting.

### `raw_server`: Tokio without the framework

`raw_server` serves the same protocol directly on Tokio: one task per connection reads, answers
every complete line and writes the replies of one read with one call. It shows what the runtime
and the kernel allow, and so what the framework costs. Sessions keep their name and ECHO count,
so `pipeline` checks it like the other servers, but there is no middleware, session limit,
timeout or graceful shutdown, and `run_pipeline.py` does not run it.

```sh
BENCH_THREADS=6 BENCH_RUNTIME=percore taskset -c 0-5 target/release/raw_server &
BENCH_THREADS=16 RT_MAX_IO_EVENTS=256 RT_MAX_IO_EVENTS_BUSY=61 taskset -c 6-15,22-27 \
  target/release/pipeline run 127.0.0.1:4040 5000 10 32 1 $! raw-percore-5000
```

`BENCH_PORT`, `BENCH_THREADS` and `BENCH_RUNTIME` (`multithread` or `percore`) work as for
`bench_pipeline`, and so do the
runtime settings `RT_EVENT_INTERVAL`, `RT_GLOBAL_QUEUE_INTERVAL`, `RT_MAX_IO_EVENTS` and
`RT_MAX_IO_EVENTS_BUSY`; `raw_server` ignores `RT_DISABLE_LIFO` and `RT_METRICS`. With
`RAW_WRITER_TASK=1` the reading task queues the replies for a separate writer task per connection
instead of draining them on the connection's own task as `supersocket-rs` now does; the difference
to the default inline writes is the cost of that task hand-over.

### Why throughput is at most about twice .NET's

In this loopback test, most of the work is the kernel's. `perf` puts over 80% of the Rust server's
CPU time per request in the kernel's TCP and loopback code; user space takes about 0.8–0.9 µs per
request, against about 4.2 µs for .NET. Both servers pay for the kernel's part (.NET somewhat
more), and a leaner user space only shortens the rest: in the first table of this section the
framework reaches 88–97% of `raw_server` and serves 1.33 to 2.14 times as many requests as .NET,
while `raw_server` itself serves at most 2.34 times at 5,000 connections. At 10,000 connections,
where .NET slows down more, the two served 2.28 and 2.45 times as many.

## Mixed workload (local echo, cross-session relay, broadcasts and churn)

The closed-loop `run` benchmark exercises almost no cross-thread wake-ups. In a server that spreads
connections over dedicated `current_thread` runtimes while sharing one `SessionContainer`
(`BENCH_RUNTIME=dedicated` in `crates/supersocket/examples/bench_pipeline.rs`),
new connections, cross-session sends and broadcasts all arrive through each worker runtime's
external injection queue, which is checked only every `global_queue_interval` ticks while local
work is ready. The `mixed` subcommand of `pipeline` runs all four workloads at once so runtime
settings and broadcast strategies can be evaluated together.

### Protocol extensions in `bench_pipeline`

`examples/bench_pipeline` keeps every existing command, environment variable and mode unchanged
(the C# comparison server does not implement these extensions):

| Command | Request | Reply to sender | Pushed to receiver(s) |
|---|---|---|---|
| Register key on `NAME` | `NAME <name>` | `OK name=<name>` | — (binds `<name>` via `Session::bind_key`, released on rebind or close) |
| Cross-session relay | `RELAY <target> <payload>` | `OK relay`, `ERR busy` or `ERR not found` | `RELAY <payload>` via `SessionContainer::get_by_key` + `try_send_vectored` |
| Broadcast (locked) | `BROADCAST locked <payload>` | `OK broadcast reached=<n> refused=<m>` | `BROADCAST <payload>` via `try_send` inside `SessionContainer::for_each` (holds container read lock throughout) |
| Broadcast (snapshot) | `BROADCAST snapshot <payload>` | `OK broadcast reached=<n> refused=<m>` | `BROADCAST <payload>` via `SessionContainer::all`, releasing the read lock before calling `try_send` |

In `BENCH_RUNTIME=percore` mode each thread runs its own `Server` with its own `SessionContainer`,
so `RELAY` and `BROADCAST` only reach sessions on the same server. On Linux, where `SO_REUSEPORT`
spreads connections across listeners, relays to sessions on other servers return `ERR not found`
and broadcasts only cover one server's share (on macOS `SO_REUSEPORT` routes all connections to one
listener). That makes `percore` the no-cross-thread baseline.

In `BENCH_RUNTIME=dedicated` mode, `bench_pipeline` builds one `WorkerPool` with `BENCH_THREADS`
dedicated `current_thread` worker threads (`supersocket-worker-<index>`) and one `Server` started
from a small `current_thread` runtime that only accepts and coordinates. Accepted connections are
assigned round-robin across the workers while sharing one `SessionContainer`, so `RELAY` and
`BROADCAST` reach every connected session regardless of which worker runs it, unlike `percore`.
`BENCH_HANDOFF=enter|reregister` (default `enter`) chooses how accepted sockets reach a worker,
`RT_EVENT_INTERVAL` and `RT_GLOBAL_QUEUE_INTERVAL` apply to the workers' runtimes, and settings
that cannot apply through the public `WorkerPool` API (`RT_MAX_IO_EVENTS`,
`RT_MAX_IO_EVENTS_BUSY`, `RT_DISABLE_LIFO`, `RT_METRICS`) are rejected.

### Commands and configuration

```sh
cargo build --release -p supersocket --example bench_pipeline
cargo build --release -p supersocket-bench --bin pipeline

# Start the server in default (multithread), percore or dedicated worker-pool mode:
BENCH_PORT=4040 BENCH_THREADS=4 target/release/examples/bench_pipeline &
# BENCH_PORT=4040 BENCH_THREADS=4 BENCH_RUNTIME=percore target/release/examples/bench_pipeline &
# BENCH_PORT=4040 BENCH_THREADS=4 BENCH_RUNTIME=dedicated BENCH_HANDOFF=enter target/release/examples/bench_pipeline &
server=$!

# Run the mixed workload (200 connections, 3 s measurement, 32-byte payload):
BENCH_THREADS=4 BENCH_WARMUP_SECONDS=1 BENCH_REMOTE_PERCENT=10 \
  BENCH_BROADCAST_SECONDS=1 BENCH_BROADCAST_MODE=locked BENCH_CHURN_RATE=20 \
  target/release/pipeline mixed 127.0.0.1:4040 200 3 32 "$server" mt-locked

# Compare with snapshot broadcasts:
BENCH_THREADS=4 BENCH_WARMUP_SECONDS=1 BENCH_REMOTE_PERCENT=10 \
  BENCH_BROADCAST_SECONDS=1 BENCH_BROADCAST_MODE=snapshot BENCH_CHURN_RATE=20 \
  target/release/pipeline mixed 127.0.0.1:4040 200 3 32 "$server" mt-snapshot

kill -INT "$server" && wait "$server"
```

`pipeline mixed <address> <connections> <seconds> <payload> <server pid> <label>` reads the
existing runtime and client variables (`BENCH_THREADS`, `BENCH_WARMUP_SECONDS`, `RT_*`) plus:

| Variable | Default | Meaning |
|---|---:|---|
| `BENCH_REMOTE_PERCENT` | `10` | Percentage (`0`–`100`) of worker connections that run closed-loop `RELAY` to rotating peer connections instead of local `ECHO`. Non-zero values require at least 2 connections. |
| `BENCH_BROADCAST_SECONDS` | `1` | Seconds (`>= 0`) between `BROADCAST` bursts from one control connection (`ctrl_0`). Set `0` to disable broadcasts. |
| `BENCH_BROADCAST_MODE` | `locked` | Server broadcast implementation: `locked` (`for_each` holding the read lock) or `snapshot` (`all` snapshot before `try_send`). |
| `BENCH_CHURN_RATE` | `20` | New short-lived connections opened per second (`>= 0`). Each completes `READY`, `NAME`, and one `ECHO`, then closes. Set `0` to disable churn. |

During warmup, all active workloads run with warmup-tagged payloads; before the timed window starts,
all senders synchronize and every worker runs a `WHOAMI` fence to drain trailing warmup pushes.
The same fence runs at the end of the timed window so in-flight relays and broadcasts are accounted
for cleanly before shutting down.

### Annotated sample output

`pipeline mixed` prints one compact JSON line to stdout. The sample below is pretty-printed and
annotated from a short local macOS smoke run (do not draw cross-host performance conclusions from
laptop numbers):

```jsonc
{
  "kind": "mixed",
  "label": "mt-locked",
  "config": {
    "address": "127.0.0.1:57697",
    "connections": 200,          // Total steady worker connections (excluding ctrl_0 and churn)
    "local_connections": 180,    // Workers running closed-loop ECHO
    "remote_connections": 20,    // Workers running closed-loop RELAY to rotating peers
    "seconds": 3,                // Requested measurement window length
    "warmup_seconds": 1,         // Warmup length before the measurement window
    "payload_bytes": 32,         // Requested payload length for ECHO, RELAY and BROADCAST
    "remote_percent": 10.0,      // Configured BENCH_REMOTE_PERCENT
    "broadcast_seconds": 1.0,    // Configured BENCH_BROADCAST_SECONDS (0 disables)
    "broadcast_mode": "locked",  // Configured BENCH_BROADCAST_MODE (locked or snapshot)
    "churn_rate": 20.0,          // Configured BENCH_CHURN_RATE (connections/s, 0 disables)
    "client_threads": 4          // Client Tokio worker threads (BENCH_THREADS)
  },
  "seconds": 3.008668208,        // Actual elapsed seconds including final in-flight drain
  "local": {                     // All closed-loop ECHO requests on local workers
    "count": 274654,
    "p50_us": 1955.583,
    "p99_us": 2421.084,
    "p999_us": 3270.625,
    "max_us": 4015.583,          // Exact maximum across every request (not sampled)
    "errors": 0,
    "timeouts": 0
  },
  "remote": {                    // Delivered RELAY messages (sender write -> receiver read)
    "count": 30514,              // Lines received by peers (matches sent_ok when none drop)
    "sent_ok": 30514,            // OK relay replies received by senders
    "p50_us": 1968.25,
    "p99_us": 2442.167,
    "p999_us": 3329.083,
    "max_us": 3972.583,
    "errors": 0,                 // Sender ERR replies (e.g. ERR not found / ERR busy), I/O or parse errors
    "timeouts": 0
  },
  "broadcast": {                 // Broadcast fan-out delivery (control write -> worker read)
    "bursts": 3,                 // Completed BROADCAST commands from ctrl_0
    "count": 600,                // Total BROADCAST lines received by worker connections
    "reached": 603,              // Sum of server-reported reached (200 workers + ctrl_0 per burst)
    "refused": 0,                // Sum of server-reported refused (full send buffer / closed)
    "min_reached": 201,          // Smallest reached count across bursts (null if 0 bursts)
    "max_reached": 201,          // Largest reached count across bursts (null if 0 bursts)
    "p50_us": 2682.459,
    "p99_us": 3492.042,
    "p999_us": 3643.959,
    "max_us": 3643.959,
    "errors": 0,                 // Control/parse errors plus server-reported refused deliveries
    "timeouts": 0
  },
  "local_during_burst": {        // Subset of local ECHO requests that overlapped a burst window
    "count": 1252,
    "p50_us": 2267.166,
    "p99_us": 3234.375,
    "p999_us": 3365.042,
    "max_us": 3454.458,
    "errors": 0,
    "timeouts": 0
  },
  "churn": {                     // Short-lived connections: connect -> READY -> NAME -> first ECHO
    "count": 60,
    "p50_us": 7796.25,
    "p99_us": 9566.208,
    "p999_us": 9566.208,
    "max_us": 9566.208,
    "errors": 0,
    "timeouts": 0
  },
  "per_connection_requests": {   // Completed requests per worker connection (from fairness())
    "min": 1521,
    "p1": 1521,
    "p10": 1523,
    "p50": 1526,
    "p90": 1528,
    "p99": 1530,
    "max": 1530,
    "cv": 0.0012180842191043867
  },
  "server_cpu_cores": 2.230222655378954,
  "client_cpu_cores": 2.2136040066801543,
  "server_rss_mib": 4.5625,
  "client_rss_mib": 15.078125,
  "window_start_unix": 1797448410.022594,
  "window_end_unix": 1797448413.031278,
  "client_scheduler": null       // Populated with --cfg tokio_unstable and RT_METRICS=1
}
```

### Fields and what each measurement is for

- **Latency summary objects (`local`, `remote`, `broadcast`, `local_during_burst`, `churn`)**:
  every object reports `count` (completed observations), `p50_us`, `p99_us`, `p999_us` and `max_us`
  in microseconds (`null` when `count` is `0`), plus `errors` and `timeouts`. Every completed
  observation is recorded (no strided sampling), so `max_us` is the exact worst-case wait.
- **`local`**: steady-state closed-loop `ECHO` RTT across all local connections. Measures baseline
  same-connection responsiveness while remote traffic, broadcasts and churn run concurrently.
- **`remote`**: end-to-end delivery latency from a remote worker's `RELAY` write to the peer's read
  of the pushed `RELAY <payload>` line, measured with one monotonic clock inside `pipeline`. Shows
  the cost of `SessionContainer::get_by_key` plus waking a session task on another worker thread
  through its injection queue. `sent_ok` counts `OK relay` replies to senders; on `percore` under
  Linux, cross-server relays appear in `errors` (`ERR not found`).
- **`broadcast`**: delivery latency from `ctrl_0` writing `BROADCAST` to each worker reading the
  pushed `BROADCAST <payload>` line, along with `bursts`, `reached`, `refused`, `min_reached` and
  `max_reached`. Directly compares `locked` vs `snapshot` fan-out time and back-pressure drops.
- **`local_during_burst`**: the subset of `local` requests whose in-flight interval overlapped an
  active broadcast burst (from `ctrl_0` sending `BROADCAST` until workers finish reading it).
  Isolates how much a burst stalls ordinary local traffic.
- **`churn`**: time from `TcpStream::connect` through `READY`, `NAME` and the first `ECHO` reply
  on each short-lived connection, plus `errors` and `timeouts`. Measures how long a newly accepted
  connection waits in a worker's injection queue and how much `SessionContainer` write-lock
  contention it suffers against `BROADCAST locked` versus `BROADCAST snapshot`.
- **`per_connection_requests` and `max_us`**: the existing `fairness` helper reports `min`, `p1`,
  `p10`, `p50`, `p90`, `p99`, `max` and `cv` of completed requests per worker connection. A starved
  connection completes very few requests and barely shows up in `p50` or `p99`; reading `max_us`
  together with `min`, `p1`, `p10` and `p50` catches starvation (as happened with
  `global_queue_interval(1)` above).
- **Process and window metadata**: `server_cpu_cores`, `client_cpu_cores`, `server_rss_mib`,
  `client_rss_mib`, `window_start_unix`, `window_end_unix` and `client_scheduler` match
  `pipeline run` so results line up with server `METRICS` lines and reveal client-side queueing.

### Results with a dedicated worker pool

On the machine of the [tail latency section](#tail-latency-with-thousands-of-connections), with
the server on 6 cores and `pipeline` on 16 threads on other cores: 3 alternating rounds of 10
seconds after 5 seconds of warmup, medians. 5,000 connections, 10% of them relaying to other
sessions, one broadcast to every session per second and 20 new connections per second.
`BENCH_RUNTIME=dedicated` ran 6 workers, at the `global_queue_interval` of 31 that the pool used
before, and the default runtime ran 6 worker threads. Times in milliseconds, with
`BROADCAST locked`:

| Measurement | dedicated p50 | dedicated p99 | multi_thread p50 | multi_thread p99 |
|---|---:|---:|---:|---:|
| `local`: echo on the same connection | 4.30 | 5.53 | 0.88 | 15.28 |
| `remote`: relay to another session | 6.28 | 8.62 | 8.72 | 25.75 |
| `broadcast`: delivery to every session | 8.21 | 11.75 | 10.77 | 27.73 |
| `local_during_burst`: echo during a broadcast | 4.66 | 7.35 | 0.99 | 17.14 |
| `churn`: new connection to its first reply | 8.86 | 11.35 | 13.60 | 40.05 |

- At the p99, work that crosses threads waited less than on the default runtime: with the pool
  the p99 of a relay is 3.0 times lower and that of a broadcast 2.4 times. The p99 of a new
  connection is 3.5 times lower, from 200 connections per round. Such work still queues behind a
  worker's own tasks, which occasionally showed as a stall (see the stalls during broadcasts
  below).
- Local echoes show the trade of the closed loop: a p99 2.8 times lower, a median of 4.30 ms
  against 0.88 ms, and 6% fewer echoes completed (10.43 million against 11.06 million).
- No request failed or timed out and no delivery was refused, in any round of either server.

**Broadcast under the read lock or from a snapshot** (p99 in milliseconds):

| Measurement | dedicated, `locked` | dedicated, `snapshot` | multi_thread, `locked` | multi_thread, `snapshot` |
|---|---:|---:|---:|---:|
| `broadcast` | 11.75 | 11.52 | 27.73 | 30.47 |
| `local` | 5.53 | 5.40 | 15.28 | 15.13 |
| `local_during_burst` | 7.35 | 7.16 | 17.14 | 17.74 |
| `churn` | 11.35 | 10.97 | 40.05 | 31.49 |

With the pool the two are within 4% of each other, which is no more than the rounds differ. On
the default runtime the broadcast p99 differs more between rounds (22.6 to 30.0 ms with `locked`,
25.2 to 31.6 ms with `snapshot`) than between the two. Its `churn` p99 was lower with `snapshot`,
but the rounds overlap (28.9 to 38.8 ms against 37.9 to 40.8 ms), and with 200 connections per
round a p99 rests on two or three waits: too few to settle it.

**`global_queue_interval` of the workers** (`RT_GLOBAL_QUEUE_INTERVAL`; a worker checks its
injection queue, through which relays, broadcasts and new connections arrive, every that many
tasks; 31 is Tokio's default for a current-thread runtime and was the pool's default when this
was measured). p99 in milliseconds:

| `global_queue_interval` | 2 | 4 | 8 | 16 | 31 |
|---|---:|---:|---:|---:|---:|
| closed loop, 5,000 connections: requests per second | 1,244,514 | 1,237,391 | 1,234,021 | 1,230,659 | 1,236,520 |
| closed loop: p99 | 4.67 | 4.75 | 4.58 | 4.64 | 4.53 |
| mixed: `local` | 5.38 | 5.27 | 5.55 | 5.41 | 5.34 |
| mixed: `remote` | 8.70 | 8.64 | 8.68 | 8.64 | 8.68 |
| mixed: `broadcast` | 11.45 | 11.51 | 11.48 | 11.48 | 11.58 |
| mixed: `churn` | 10.90 | 11.35 | 11.45 | 10.97 | 11.29 |

In these medians the setting changes nothing measurable between 2 and 31: the throughput stays
within 1.1% and the percentiles within what the rounds differ. One of the three mixed rounds at
31 had a single stall, with a longest wait of 73 ms for a local echo and 84 ms for a relay. The
next experiment traced such stalls to the setting, and the pool now defaults to 8. The other
results in this section were measured at 31.

**Stalls during broadcasts.** At 31, about one mixed round in ten had such a stall: the longest
wait of every measurement rose to 40–80 ms at once, while the p99s stayed where they were. To find
the cause, the mixed workload above (5,000 connections) ran 18 interleaved rounds in each of six
configurations. All but one had [probes](#stall-probes) in the server and in `pipeline`:

- a heartbeat task on every worker that wakes every 2 ms, logs gaps of 12 ms or more and, each
  time it wakes, the worker's global queue depth when 16 tasks or more are waiting;
- a sample every 10 ms of each thread's time waiting for a CPU
  (`/proc/<pid>/task/<tid>/schedstat`);
- a record of every echo that took 25 ms or more, with the worker its connection ran on.

The longest wait is that of a local echo in a round; a round counts as stalled when it reached
35 ms. Times are in milliseconds:

| Configuration | Stalled rounds | Echoes per second | Echo p99 | Longest echo wait, median / worst | Broadcast p99, median / worst |
|---|---:|---:|---:|---:|---:|
| dedicated, 31 | 8 / 18 | 1,018,824 | 6.34 | 27.55 / 77.15 | 16.18 / 63.77 |
| dedicated, 31, broadcast from a snapshot | 6 / 18 | 1,019,158 | 6.33 | 20.80 / 62.87 | 14.88 / 51.29 |
| dedicated, 31, without probes | 1 / 18 | 1,038,503 | 5.44 | 9.19 / 77.23 | 11.65 / 65.19 |
| dedicated, 8 | 0 / 18 | 1,020,506 | 6.36 | 9.82 / 19.32 | 11.91 / 20.34 |
| dedicated, 31, no broadcasts | 0 / 18 | 1,021,829 | 6.27 | 11.02 / 32.40 | — |
| multi_thread | 0 / 18 | 1,090,475 | 15.16 | 20.42 / 22.87 | 28.22 / 31.23 |

What the probes showed:

- No thread stopped. The probes caught 16 stalls, in 14 rounds. Throughout the slowest echo of
  each, the heartbeats of all six workers and of the client ran on time. No worker waited more
  than 0.26 ms for a CPU in any 10 ms sample.
- Every stall coincided with a broadcast. At its worst moment, 335 to 1,226 echoes of 25 ms or
  more were in flight. All of them ran on the five workers that did not run the broadcast, while
  the broadcasting worker went through all sessions in 2.0–2.3 ms.
- The global queues of those five workers held 195 to 504 tasks. The broadcasting worker's held
  at most 45.
- Copying the session list before sending (`snapshot`) did not help, so the lock on the session
  container is not the cause.

**Why.** The broadcast calls `try_send` for 5,000 sessions from one worker. That wakes about 4,200
connection tasks that belong to other workers. A task woken from outside its `current_thread`
runtime goes to that runtime's global queue. A worker whose own queue is not empty takes one task
from the global queue every `global_queue_interval` tasks.

A rough estimate, assuming one task poll per echo: at about 170,000 echoes per second per
worker, 31 tasks take about 0.18 ms. A backlog of 195 to 504 tasks then takes 36 to 92 ms to
drain; at 8 it takes 9 to 24 ms. Relays and new connections come in through the same queue,
which is why every measurement slowed down at once.

The probes made stalls more frequent, probably because they keep the workers busier (2% fewer
echoes). Without probes, the setting of 31 stalled in 3 of 30 mixed rounds over three
measurements.

**Another cause.** One round without broadcasts reached 32 ms for a different reason: two
workers waited up to 9 ms per 10 ms sample for a CPU, which other processes on the shared machine
had taken.

**The fix.** The pool's default is therefore 8. `WorkerPoolBuilder::global_queue_interval`
(`RT_GLOBAL_QUEUE_INTERVAL` here) still overrides it. A smaller interval drains the backlog
faster but does not prevent it: a broadcast to more sessions still queues more of them.

Measured afterwards without probes, in rounds alternating with 31:

- Closed loop, 3 rounds: at 1,000, 5,000 and 10,000 connections the throughput differed by less
  than 0.4% and the p99 by less than 3%.
- The mixed workload, 4 rounds: neither setting stalled, and the medians differed by no more than
  the rounds did.
- The mixed workload with 2,000 connections and 2,000 new connections per second, 4 rounds: at 31
  one round stalled, with every measurement reaching 43–45 ms at once, and the broadcast p99 was
  8.71 ms. At 8 no local echo waited more than 8.3 ms, the broadcast p99 was 4.58 ms and that of
  a new connection 4.93 ms instead of 6.01 ms.

**A broadcast per worker.** A prototype in which every worker delivered a broadcast to its own
sessions ran 8 alternating rounds of the mixed workload at 5,000 and at 10,000 connections. With
the broadcast from one worker, three rounds at 5,000 stalled at 31, the worst at 52 ms, and none
at 8. Delivering per worker avoided the stalls at 31 as well, but the broadcast itself got slower.
At 8, in milliseconds, medians except for the longest wait:

| Connections, broadcast | Longest echo wait, worst round | Echo p99 during a broadcast | Broadcast p50 | Broadcast p99 |
|---|---:|---:|---:|---:|
| 5,000, from one worker | 14.32 | 7.34 | 8.21 | 11.68 |
| 5,000, per worker | 9.94 | 5.94 | 8.08 | 14.06 |
| 10,000, from one worker | 24.43 | 18.18 | 21.56 | 29.94 |
| 10,000, per worker | 30.47 | 15.00 | 21.23 | 37.64 |

Echoes waited less during a broadcast, but the slowest deliveries took 20–26% longer. With the
default of 8 keeping the stalls away, that does not justify a new broadcast API.

**Socket hand-off** (`BENCH_HANDOFF`), with 2,000 connections and 2,000 new connections per
second (`BENCH_CHURN_RATE=2000`), about 20,000 new connections per round:

| Measurement | `enter` p50 | `enter` p99 | `reregister` p50 | `reregister` p99 |
|---|---:|---:|---:|---:|
| `churn`: new connection to its first reply | 2.96 | 5.83 | 4.41 | 7.12 |
| `local` | 1.42 | 1.58 | 1.43 | 1.57 |
| `remote` | 1.97 | 2.81 | 1.98 | 2.79 |
| `broadcast` | 2.77 | 8.17 | 2.83 | 7.40 |
| `local_during_burst` | 1.42 | 4.61 | 1.43 | 3.67 |

`enter`, the default, serves a new connection 33% sooner at the median and 18% sooner at the p99.
Traffic on established connections is the same. During broadcasts `reregister` had the lower
p99. No connection failed or timed out with either. Of about 60,000 broadcast deliveries, 8 were
refused with `enter` and 3 with `reregister` (a full send buffer, or a session that was closing).

### Stall probes

Set `BENCH_STALL=1` on both `bench_pipeline` and `pipeline mixed` on the same host. Each writes
`STALL` lines to stderr. [The trace format](src/stall.rs) lists the fields for each kind.
Timestamps are Unix microseconds. Only Linux samples per-thread `schedstat` counters. In the
investigation the probes cost about 2% of echoes and made stalls more frequent.

On Linux, put the release binaries under a directory in `/var/tmp`, keeping the paths
`target/release/examples/bench_pipeline` and `target/release/pipeline`. Run the driver as root.
It runs both programs as `nobody` at nice 10 and stops both when it is interrupted. Pass the
result directory it prints to the analyzer.

```sh
STALL_GROUPS="default gqi31 off" ROUNDS=3 bash tools/bench/bench_stall.sh /var/tmp/run
python3 tools/bench/analyze_stall.py /var/tmp/run/stall.XXXXXXXX
```

Omit `STALL_GROUPS` to rotate through all six groups. `default` runs the dedicated pool with its
default interval of 8, `gqi31` sets 31, `snapshot` copies the session list before a broadcast,
`nobcast` skips broadcasts, `multi` uses the multi-thread runtime and `off` is `default` without
probes. The defaults are `SERVER_CPUS=2-7`, `CLIENT_CPUS=8-15,24-31`, `PORT=24040`, `ROUNDS=18`
and `BUDGET_SECONDS=2280`.
For traces collected by hand, pass `--workers N` if the dedicated pool had other than six workers.

The analyzer rejects a round in which a request failed or timed out or a measured connection
missed a broadcast. It reports refused deliveries without rejecting the round, because a
broadcast also goes to churn connections that may be closing.

## Isolated Rust optimization experiments

The parsing and vectored-reply optimizations are now applied to the workspace. To reproduce the
historical A/B comparison, use its archived **pre-optimization** source in a separate directory;
`prepare` rejects source that no longer matches that baseline before building anything:

```sh
bench_repro_dir="$(mktemp -d)"
tar -xzf tools/bench/results/2026-11-01-rust-optimizations/baseline-source.tar.gz -C "$bench_repro_dir"
cd "$bench_repro_dir/snapshot"
git init -b codex/bench-repro
git add .
git -c user.name=Benchmark -c user.email=benchmark@example.invalid commit -m "chore: 保存性能实验基线"
cargo fetch --locked
```

Run the commands below from that snapshot directory, using the Rust version recorded in the report.

`optimize_pipeline.py` snapshots the current workspace (including uncommitted example/tool files)
into a temporary directory. It builds a fixed client and five server variants without replacing
the workspace's source or binaries:

- `baseline`: unchanged Rust server, ordinary release profile.
- `parse`: borrow UTF-8 text when decoding a command instead of creating an intermediate String.
- `vectored`: assemble ECHO replies with the existing `send_vectored` API instead of `format!`.
- `parse_vectored`: both source changes.
- `parse_vectored_lto`: both source changes, plus Thin LTO and one codegen unit.

```sh
python3 tools/bench/optimize_pipeline.py prepare \
  --output tools/bench/results/my-optimization/builds
python3 tools/bench/optimize_pipeline.py run \
  --builds tools/bench/results/my-optimization/builds/builds.json \
  --output tools/bench/results/my-optimization/screen \
  --rounds 3 --warmup 5 --seconds 8
```

Preparation runs parser compatibility tests against both implementations and the common wire
validation against every executable. The build manifest contains source/executable hashes,
patches and compiler settings. Executables remain in the recorded temporary directory; if they
have been removed, run `prepare` again into a new output directory.

Each candidate has its own adjacent control sample, with alternating run order and candidate
rotation between rounds. The first three candidates compare with `baseline`; the LTO variant
compares with the same `parse_vectored` source under the ordinary profile. Thus its result measures
the combination of Thin LTO and `codegen-units=1`, not source changes or Thin LTO alone.

Use `--variants parse,vectored`, `--scenarios 1:1,100:1,1000:1,100:16` and `--rounds 6` to select
follow-up cases. `--reference baseline` explicitly compares a complete candidate with the original
implementation. A three-pair screen is exploratory: report all paired ratios and their ranges;
small or directionally inconsistent changes need more evidence before adoption. This experiment
does not test buffer pooling, Future representation, substring search, or PGO.

The [2026-11-01 hot-path report](results/2026-11-01-rust-optimizations/report.md) preserves the
three-pair screen, an independent eight-pair confirmation, idle-memory checks, source snapshot
and candidate patches. It distinguishes small observed changes from repeatable performance claims.
