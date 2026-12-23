# Comparison with other TCP frameworks

`run_compare.py` measures line-echo servers of several frameworks with the same client on one
Linux machine, and `report.py` turns the results into a self-contained HTML page (in Chinese).

| Server | What it is |
|---|---|
| `supersocket-rs` | `examples/bench_echo`: this project with default settings |
| `rust-tokio` | `raw_echo`: `tokio::net` without a framework |
| `rust-std` | `raw_echo` with `BENCH_RUNTIME=threads`: `std::net`, one blocking thread per connection |
| `supersocket-net` | SuperSocket 2.1.0 with `LinePipelineFilter` |
| `hpsocket` | HPSocket.Net 6.0.9.2 on the native HP-Socket library that its package contains |
| `dotnet-socket` | `System.Net.Sockets.Socket`, one async loop per connection |
| `kestrel` | A Kestrel `ConnectionHandler`, after the Telnet handler of [KestrelApp](https://github.com/xljiulang/KestrelApp) |

All of them do the same work: cut the stream at CRLF, decode each line to a string, hand it to the
application, encode it again and send it back. `TCP_NODELAY` is on and the backlog is 1024. These
settings also differ from the defaults:

- The .NET servers use the server garbage collector (`idle-workstation` uses the other one).
- HP-Socket cuts the lines in the handler, not with the terminator adapter of the package
  (`BENCH_HP_FRAMING=adapter` selects it; with 16 requests in flight it was about 13% slower). It
  accepts up to 100,000 connections and gets `2 * CPUs + 2` workers, which is its own default,
  because it would otherwise count CPUs that the server is not allowed to use.
- SuperSocket.NET sends every reply on its own. The other servers send the replies to all the lines
  of one read together, which matters with 16 requests in flight.
- The raw Rust servers keep a 4 KiB read buffer per connection, also while it is idle.

## Run it

Needs Linux with cgroup v2, `taskset`, Python 3, Rust and the .NET 10 SDK.

```sh
cargo build --release -p supersocket-bench
cargo build --release -p supersocket --example bench_echo
for project in SocketEcho KestrelEcho SuperSocketEcho HpSocketEcho; do
  dotnet build -c Release tools/bench/compare/dotnet/$project
done

# Only the wire contract: split, joined and long lines, UTF-8, several sessions, resets.
python3 tools/bench/compare/run_compare.py --output /tmp/compare-check --validate-only

# The comparison. The runner itself stays off the CPUs of the servers and the client. The scope
# gives it a control group of its own, so that it can tell other jobs from the benchmark.
systemd-run --user --scope \
  taskset -c 0,1,16,17 python3 tools/bench/compare/run_compare.py --output /tmp/compare
python3 tools/bench/compare/report.py /tmp/compare
```

The default CPU sets are for a Ryzen 9 9950X, where CPUs n and n + 16 are the two threads of one
core: the server has the 12 threads of 6 cores and the client the 16 threads of the 8 cores with the
other L3 cache. Choose others with `--server-cpus`, `--client-cpus` and `--paced-cpus`, and set
`--client-threads` and `--paced-threads` to the number of CPUs the client gets: its threads never
sleep, so more threads than CPUs would slow it down.

## What is measured

- **Closed loop** (`c100`, `c1000`, `c10000`, `c100-d16`, `c1000-1k`): each connection sends its next
  requests when it has the replies to the last ones. With few connections some servers do not use
  all of their CPUs, so look at `cores` too. The mean latency follows from the throughput
  (requests in flight / throughput), so it is no independent result.
- **Fixed rate** (`paced-*`): 1,000 connections send 100,000 or 500,000 requests per second, whether
  or not the server keeps up. Latency counts from the time a request was due. Every server has the
  same load here, so this is the comparison of latencies, and of the CPU that the load takes.
- **Idle memory** (`idle`, `idle-workstation`): the server's RSS before and after 10,000 connections
  that each exchanged one line, with both garbage collector modes for .NET. Socket buffers in the
  kernel are not part of it.

Every sample has a fresh server process. Those under load have 3 seconds of warmup and 4 seconds of
measurement. The order
of the servers rotates from round to round. The client runs with `BENCH_CLIENT=percore`: with few
connections, a client on Tokio's multi-thread runtime parks its workers so often that it limits a
fast server and not a slow one.

## Other jobs on the machine

Measure on an idle machine if you can. Otherwise the runner waits until everything outside its
control group uses less than `--quiet-cores` cores (default 2), and repeats a sample if other jobs
used more while it ran. Samples that ran to the end and were set aside stay in `results.json` under
`disturbed`; a burst of other work stops a sample at once. After `--attempts` such tries the sample
counts as failed, and the report lists it. An interrupted run continues with `--resume`.

This matters most for servers whose threads sleep between requests, as Tokio's workers do: with
100 connections, `supersocket-rs` handled 1.1 million requests per second while other jobs used
0.2 cores and 0.65 million while they used 3.6. `queued_threads` in the results is the average
number of server threads that were ready but waited for a CPU.

## Results

[2026-12-23, Linux x64](../results/2026-12-23-linux-x64-frameworks/report.html): 3 rounds with
`--quiet-cores 4`, because the machine was never idle for long. Download the page to view it.
`results.json` next to it has every sample. `extra` holds samples of a second run with a stricter
limit that was not finished (`extra_metadata` has its settings). The chart of the background load
and the text about quiet moments use them; the medians do not. `worker-pool.json` compares
`bench_pipeline` on the default runtime and on a `WorkerPool` with 100 connections, with the
commands that were used.
