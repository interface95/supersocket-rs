# TCP echo at 10,000 active connections on Linux x64

The ordinary release build with `RT_EVENT_INTERVAL=66 RT_MAX_IO_EVENTS=192` met all three
targets on the initial six-round medians (`fine`). Throughput rose 0.29%, p50 fell 1.35%
and p99 fell 1.31% (0.48 ms). Only three of six paired rounds met all three targets.
**The repeat did not reproduce this result.** Median p50 rose 3.09% and only two of six
paired rounds met all three targets. The framework defaults are unchanged.

[Reproduce the comparison](../../README.md#tuning-for-10000-active-connections) ·
[Per-run measurements](samples.csv)

## How the comparison works

- SuperSocket.rs `3a0d468`, rustc 1.100.1, Tokio 1.54.1, Ubuntu 24.04.4, Linux 6.8.0-137-generic.
  Ryzen 9 9950X, 16 physical cores, 186 GiB of visible memory. Server on CPUs 2–7,
  client on 10–15, six workers each, separate L3 caches. Background work was not isolated.
- Fresh server per run, loopback TCP with TCP_NODELAY, 32-byte ASCII ECHO body, one request
  in flight per connection. The `pipeline` client connected and named each session before
  four seconds of warmup, timed six seconds plus the final drain, checked every reply and
  verified each session's count with STATS. It sampled one RTT in 16 with staggered offsets.
- The client always used ordinary release and default scheduling in the six-round tests.
  The server's `e` is the task interval between I/O checks, `m` the maximum events per
  poll. The default was 61 and 1,024. The `fast-` builds also used thin LTO, one codegen
  unit and `-C target-cpu=native`. Their difference from default includes both changes.
- Three screening batches (`scan`, `scan2`, `scan3`) used two seconds of warmup and three
  seconds of measurement. Some screening overlapped compilation on other cores. The
  tables below exclude these 42 exploratory samples.

## Six-round tests

Each batch ran all six permutations of default, tuned and tuned with the alternative
build. The first batch (`strict`) tried interval 68. After p50 rose, the second (`fine`)
tried 66 with the same event cap. Each batch has its own fresh default. Each column
uses the median of the individual runs. Latencies are milliseconds throughout.

| Batch | Server | Requests/s | p50 | p99 | p99.9 | Server RSS MiB |
|---|---|---:|---:|---:|---:|---:|
| strict | default | 1,078,153 | 1.188 | 36.456 | 40.629 | 52.48 |
| strict | e68m192 | 1,049,867 | 1.323 | 36.008 | 41.048 | 52.45 |
| strict | fast-e68m192 | 1,079,126 | 1.230 | 35.045 | 39.282 | 52.31 |
| fine | default | 1,067,208 | 1.250 | 36.365 | 42.738 | 52.47 |
| fine | e66m192 | 1,070,271 | 1.233 | 35.888 | 39.020 | 52.39 |
| fine | fast-e66m192 | 1,090,340 | 1.261 | 35.700 | 39.733 | 52.30 |

The targets were throughput at least as high, p50 at most as high and p99 strictly
lower than default. The percentages compare unrounded medians within a batch. The last
column instead compares all three metrics to the default run in the same round.

| Server | Requests/s | p50 | p99 | p99.9 | Rounds meeting all targets |
|---|---:|---:|---:|---:|---:|
| e68m192 | −2.62% | +11.41% | −1.23% | +1.03% | 0/6 |
| fast-e68m192 | +0.09% | +3.57% | −3.87% | −3.31% | 1/6 |
| e66m192 | +0.29% | −1.35% | −1.31% | −8.70% | 3/6 |
| fast-e66m192 | +2.17% | +0.87% | −1.83% | −7.03% | 4/6 |

For e66m192, p99 improved in five rounds but its range (35.25–36.57 ms) overlapped
default (36.01–37.29 ms). The smallest per-connection count in any of the six
runs was 493 completed requests, versus 495 for default. The small
median changes do not establish a repeatable gain on every run.

The separate `repeat` batch verified the checked-in script at interval 66 on the
same host, starting with `PORT=24040`. Some runs overlapped light shell fixture tests.
We kept those measurements separate from `fine` because even small changes in host
activity can affect these short runs.

| Repeat server | Requests/s | p50 | p99 | p99.9 | Server RSS MiB | Rounds meeting all targets |
|---|---:|---:|---:|---:|---:|---:|
| default | 1,064,610 | 1.259 | 36.462 | 41.897 | 52.46 | — |
| e66m192 | 1,067,938 | 1.297 | 36.361 | 42.281 | 52.46 | 2/6 |
| fast-e66m192 | 1,078,080 | 1.355 | 36.015 | 41.514 | 52.28 | 2/6 |

Compared with the repeat default, e66m192 gained 0.31% in throughput and reduced p99
by 0.27%. Both builds missed the p50 target, with increases of 3.09% for e66m192
and 7.66% for fast-e66m192.

## Trading throughput for lower tail latency

Earlier three-round tests (`confirm`) compared two alternatives to the default server.
The dedicated pool kept a shared session container. The bounded batch limited I/O to
256 events per poll and 61 while busy. It ran separately after the other groups.

| Server | Requests/s | p50 | p99 | p99.9 |
|---|---:|---:|---:|---:|
| default | 1,067,144 | 1.229 | 36.644 | 44.516 |
| dedicated | 820,454 | 12.083 | 22.896 | 28.826 |
| bounded | 723,833 | 13.426 | 20.585 | 23.707 |

In two separate instrumented runs (`diag`), the default server averaged 2,177 local
queue overflows/s and the median global queue held 8,951 tasks. With bounded I/O,
these fell to 10.2/s and zero. An overflow moves tasks to the global queue. Requests
can wait there while other connections keep making progress. The client also had
overflows, and bounded I/O reduced throughput. These probes cannot isolate how much of
the RTT came from server scheduling or establish the queue depths for e66m192.

## Runtime context

These are three-round medians from separate batches at 10,000 active connections.
The raw servers handle the wire protocol and session count without the framework's
middleware and command filters. The .NET builds used Server GC and six logical
processors. SuperSocket.Server and Command were precompiled NuGet packages at 2.1.0.
The .NET 11 runtime-async switch affected the application assembly only.

| Batch | Implementation | Requests/s | p50 | p99 | Server RSS MiB |
|---|---|---:|---:|---:|---:|
| runs | Tokio raw | 1,113,353 | 1.259 | 32.587 | 61.23 |
| runs | SuperSocket.rs default | 1,069,686 | 1.292 | 35.954 | 52.58 |
| runs | .NET 10.0.16 Socket | 821,308 | 11.940 | 25.215 | 113.57 |
| runs | SuperSocket on .NET 10.0.16 | 361,310 | 25.906 | 50.611 | 393.75 |
| async | SuperSocket on .NET 11.0.0, Async2 off | 489,569 | 19.915 | 27.816 | 521.41 |
| async | SuperSocket on .NET 11.0.0, Async2 on | 494,617 | 19.751 | 28.695 | 523.71 |

The client approached its six-core limit in some runs. This short closed-loop test
measures end-to-end latency at fixed concurrency. Fixed arrival rates, TLS, remote
networks and longer runs with more GC cycles may give different results.

## Reading the CSV

`bench_latency.sh` reproduces the `strict` and `fine` comparisons. The `repeat` batch
uses the same labels as `fine` for the script verification run. Other batches provide
context from earlier runs. The native .NET Socket helper is not bundled.

- `runs` uses `raw` and `rs` for Tokio and SuperSocket.rs, `net` and `ss` for Socket and
  SuperSocket on .NET 10. In `async`, `native` and `ss` use .NET 11 with Async2 `-off` or `-on`.
- `confirm` and `diag` use the Rust labels above. In `confirm`, `net10`, `dotnet` and
  `async2` mean SuperSocket on .NET 10, .NET 11 off and .NET 11 on, respectively.
  For `diag`, global queue depth is the median of in-window snapshots. Overflow rate
  is the counter difference between the first and last such snapshots divided by elapsed seconds.
- `pilot` labels identify single-run scheduling experiments. Check both `server_settings`
  and `client_settings` for overrides. In the scans, `q` is the global queue check interval.
- For `kind=result`, `rps` counts completed requests per second, `*_us` are microseconds,
  and CPU figures are average cores used. `min_requests` is the lowest completed count
  on any connection in the run. `cv` is the standard deviation of per-connection counts
  divided by their mean. For `kind=idle`, `before_mib` and `after_mib` are server RSS
  before and after opening sessions. Their difference in KiB divided by the connection
  count gives `incremental_kib_per_connection`.
