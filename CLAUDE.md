# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

If the import below is missing from context, read the repository root's `AGENTS.md` before
starting work. Delegate large tasks to subagents. Use a fresh worktree for each bug fix or
large task. For each task worktree, open or update the pull request after verification
and independent review unless the user requested local-only work. Remove the worktree
once the merge is confirmed and the worktree is clean.

@./AGENTS.md

## What this is

supersocket-rs: a socket server framework on tokio that follows the architecture of .NET
SuperSocket (pipeline filters cut bytes into packages → packages are handled per session →
commands, middleware, TLS, WebSocket on top). Preview releases (`0.1.0-preview.N`) are on crates.io.
MSRV is Rust 1.85, edition 2024.

## Commands

CI (`.github/workflows/ci.yml`) runs exactly these; run the relevant ones before calling work done:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo clippy --workspace --all-targets -- -D warnings            # no features must build too
cargo test --workspace --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo hack check --workspace --each-feature --no-dev-deps       # every feature alone
cargo +1.85 check --workspace --all-features --all-targets      # MSRV
cargo deny check                                                # advisories/licenses, deny.toml
python3 scripts/publish.py --dry-run                            # every crate packages for crates.io
```

Releases go to crates.io from a `v*` tag; `RELEASING.md` has the steps.

Tests:

- Unit tests live inside each crate: `cargo test -p supersocket-proto`,
  `cargo test -p supersocket-websocket --features deflate`.
- Integration tests live in `crates/supersocket/tests/`. Most have `required-features` in
  `crates/supersocket/Cargo.toml`; without the feature the test binary is **silently skipped**,
  so pass it:
  ```sh
  cargo test -p supersocket --features websocket --test websocket -- silent_clients
  cargo test -p supersocket --features websocket,client,tls --test websocket_client
  cargo test -p supersocket --features http --test http
  cargo test -p supersocket --features udp --test udp
  cargo test -p supersocket --features quic --test quic
  cargo test -p supersocket --features quic,client --test quic_transport
  cargo test -p supersocket --features json,websocket --test json
  cargo test -p supersocket --test server -- echo_handles          # server/connection/transport need none
  ```
- Doctests of one crate: `cargo test -p supersocket-server --doc`.

Fuzzing (`fuzz/` is a separate workspace, needs nightly, run from the repo root):

```sh
cargo fuzz list
cargo fuzz run proto_filters -- -max_total_time=20 -max_len=4096
```

Examples (`crates/supersocket/examples`; the README lists which features each needs):

```sh
cargo run --example echo_server                                 # nc 127.0.0.1 4040
cargo run --example websocket_echo_server --features websocket,deflate
```

Benchmarks (`tools/bench`, workspace member `supersocket-bench`; see `tools/bench/README.md`):

```sh
cargo run --release -p supersocket --example bench_echo &
cargo run --release -p supersocket-bench -- pingpong 127.0.0.1:4040 100 10 32 1 <server pid> rust
python3 tools/bench/run_pipeline.py --validate-only --output /tmp/pipeline-validation
```

`scripts/websocket_deflate_interop.py` checks permessage-deflate against the Python
`websockets` library; its docstring has the commands.

## Workspace layout

Bottom-up dependency order. Each crate's `lib.rs` doc comment is the best short overview.

| Crate | Role |
|---|---|
| `supersocket-proto` | `PipelineFilter` trait, built-in filters, `TextPackage`/`CommandPackage`, `ProtocolError`, `head_length` (shared by the WebSocket handshake and HTTP). No tokio dependency. |
| `supersocket-connection` | Shared by server and client: `PackageReader` (reads and cuts packages, holds no buffer while idle), `SendQueue` (batched writes, back-pressure, `try_send`), `catch_panic`, `Rewind`, gzip. |
| `supersocket-server` | `Server`/`ServerBuilder`, `Session`, commands, middleware, `StreamLayer`, options and config loading, PROXY protocol, TLS. |
| `supersocket-client` | `EasyClient` with a `Connector` chain (TCP or proxy first, then TLS, gzip, custom). |
| `supersocket-websocket` | RFC 6455 server on `supersocket-server`, client on `supersocket-client`, permessage-deflate, fragmented sending. |
| `supersocket-udp` | `UdpListener`: a `Listener` that serves datagrams as sessions keyed by a `SessionKey`. A receive task of its own demultiplexes datagrams, so live sessions never depend on the server accepting. |
| `supersocket-kcp` | KCP over UDP: `KcpListener` / `KcpListenerFactory` (standard KCP and the .NET SuperSocket.Kcp hello handshake) and optional `KcpConnector` on `supersocket-client`. |
| `supersocket-quic` | QUIC over UDP (`quinn` + `rustls`): `QuicListener` / `QuicListenerFactory` serving each bidirectional stream as a session with `QuicInfoExt`, and optional `QuicConnector` / `QuicConnection` stream multiplexing on `supersocket-client`. |
| `supersocket-http` | HTTP/1.1: `HttpFilter`, `HttpResponse`, keep-alive, Server-Sent Events. |
| `supersocket-macros` | The `#[command]` attribute generates typed registrations for optional command discovery. |
| `supersocket` | Facade: re-exports, `prelude`, feature forwarding. **All examples and integration tests live here.** |
| `tools/bench` | Load generator, `publish = false`. |

Features (`tls`, `config`, `client`, `proxy`, `websocket`, `gzip`, `codec`, `deflate`, `json`,
`command-discovery`, `udp`, `kcp`, `quic`, `http`) are forwarded by `crates/supersocket/Cargo.toml` with `?/` syntax. A
new optional feature needs an entry there and in the feature list in `crates/supersocket/src/lib.rs`.

## Architecture

### Connection lifecycle (server)

`crates/supersocket-server/src/connection.rs` is the heart. Each kind of connection (plain TCP,
TLS, with stream layers, Unix socket, `Server::serve_connection`, custom `Listener`) has its own
`serve_*` entry so a task carries only the state it needs; all funnel into `start` →
`run_session`. Listeners from the options are `Endpoint`s (TCP or Unix) bound in `Server::start`
and driven by `accept_loop`; TCP with stream layers and Unix sockets share `serve_endpoint` for
the PROXY header, the accept hook and TLS. Custom `Listener`s run in `custom_accept_loop` and
feed `serve_stream`:

1. `accept`: the `on_accept` hook (before TLS, for cheap rejection), session id, tracing span,
   and the `handshake_timeout` deadline starts.
2. PROXY protocol header (if the listener enables it) → TLS handshake → `StreamLayer`s, all
   within that deadline. Bytes read too early are passed on as `buffered` into
   `PackageReader::with_buffered` (the client uses `Rewind` for the same purpose).
   Global stream layers run before local layers. A listener's `ConnectionFactory` overrides
   the global one and creates the I/O halves under the same deadline.
3. `start` creates the session state first and passes it with connection metadata to the
   filter factory. Both run under `catch_panic_sync`. The initial filter and each replacement
   receive the state through `set_context`.
4. `run_session`: drives outbound writes inline on the connection task (`SendQueue::writer` /
   `QueueWriter`); runs middleware
   `register_session` in `order()` (a rejection, panic, timeout or closure rolls back the
   already-registered middleware in reverse); unless `require_handshake` is set, `connect` adds
   the session to the `SessionContainer` and runs `SessionState::on_connected` + `on_connected`.
   The container owns publication and application keys even with a custom `SessionStore`.
5. `read_loop`: with `require_handshake`, packages are handled serially until a handler calls
   `session.complete_handshake()`, then the session connects. Otherwise `handle_package` runs
   serially or through a `JoinSet` (`PackageHandling::Concurrent`). A failing handler goes to
   `on_error`, whose `ErrorAction` decides whether the session closes. An optional
   `PackageHandlingScheduler` runs after the handshake, inside the package timeout. Closing
   cancels queued work and blocked error handlers while running handlers can drain.
6. Close: `PackageHandler::closing` (goodbye message; connected sessions only) →
   `close_send_queue` → wait for the writer up to `close_timeout` → remove from the container →
   middleware `unregister_session` in reverse → `SessionState::on_closed` / `on_closed`
   (connected sessions only). A `Cleanup` drop guard repeats the essential steps if the task
   unwinds. A session closed with `CloseReason::Detached` (`Session::detach`) skips the goodbye,
   keeps the transport open and hands reader, writer and read-ahead bytes to the `Detaching`
   future instead.

Activity: received data (`Session::touch` in the read loop) and every successful send update
`last_received_time` / `last_sent_time`. The idle session timeout uses the later of the two; the
WebSocket pong timeout uses only the received one.

Every application callback (handlers, commands, command filters, middleware, state hooks,
filter and state construction) runs under `catch_panic` / `catch_panic_sync`: a panic becomes
`PackageError::Panicked` or a log line, never a crashed server. Keep that invariant when adding
new callbacks.

### Worker pool

`ServerBuilder::worker_pool(pool)` runs the connections of the options' TCP and Unix listeners
(with TLS, PROXY header, stream layers and connection factories) on the `current_thread` runtimes
of a `WorkerPool`, one worker per connection for its whole life. Everything else stays on the
runtime that called `Server::start`: accept loops, custom `Listener`s and `serve_connection*`,
middleware `start`/`shutdown`, `on_started`/`on_shutdown`, the idle scan, the pool supervisor and
shutdown finalization. The container, `max_connections`, session ids and shutdown stay one per
server. `ServerInner::spawn_connection` is the one place that starts a connection task; without
a pool its `ConnectionTarget::Caller` is a plain `tokio::spawn`.

- Hand-off (`handoff.rs`, selected by the hidden `WorkerHandoff`): `Enter` accepts through
  `accept_tcp_on_pool` / `accept_unix_on_pool`, which enter the next worker's `Handle` only inside
  the synchronous `poll_fn` step around `poll_accept` (the guard never crosses an await).
  `Reregister` accepts normally, takes the socket off the caller's driver with `into_std` and
  registers it on the worker with `from_std` inside the connection task.
- Round-robin: one mutex in the pool orders the workers. `Enter` chooses the worker and accepts
  under it (`WorkerPool::poll_next_worker`) and gives the turn away only when a connection was
  accepted, because the accepted socket already belongs to that worker. `Reregister` takes its
  turn with `next_worker`. Do not read the position and advance it in two steps: listeners that
  are polled at the same time would put two connections on one turn.
- Lifetime (`worker_pool.rs`): workers stop when the pool is closed or its last handle is dropped
  **and** no `Lease` is left. `Server::start` takes a lease in the critical section that
  publishes `Starting`, before the startup token exists (`Error::WorkerPool` and still `Idle` if
  the pool is closed or failed), and checks the pool again (`check_usable`) after the startup
  callbacks, just before `Running`. A start that fails drops what it still owns (its pool
  handle, the listeners of an interrupted start), then the startup token, and releases its
  lease last, under the lifecycle lock: a `shutdown()` caller on a worker may be taking its own
  lease, or waiting for that token, and this lease may be all that keeps the workers running.
  So while a shutdown waits for the server's own work (a start, its tasks, finalization), the
  server holds a lease. A second caller that waits while a first one finishes the shutdown of an
  idle server has no such lease behind it. `finish_shutdown` releases the lease together with
  the server's pool handle. A session on a worker (`on_worker` in `connection.rs`) clones that
  lease into each half it hands to `Session::detach` (`LeasedIo` in `session.rs`). A server
  never closes a pool. The pool's own lock is a leaf: a server takes it under its lifecycle
  lock, so nothing that runs under it may call out (`WorkerPool`'s `Debug` copies the state
  first and writes without the lock).
- Failure: `supervise_worker_pool` holds only a `Weak<ServerInner>` and the pool's failed token,
  is not tracked by the server, and calls `shutdown` when a worker dies. It runs until
  `finish_shutdown` (its stop token belongs to `ActiveRuntime`, not to `server.shutdown`), so a
  worker that fails during a shutdown whose callers gave up still finishes it. The tasks of the
  dead worker are dropped, so only the `Cleanup` guard runs for its sessions: they leave the
  container, but `unregister_session` and the close callbacks do not run.
- Shutdown of a server with a pool spawns finalization on the runtime that started it
  (`ActiveRuntime`), wherever `shutdown` is awaited. That is a worker only if `Server::start`
  was called on one. `FinalizeGuard` runs `finish_shutdown` even if that task is dropped. A
  `shutdown()` future holds a lease of its own while it is polled on a worker of
  the server's pool, so the task is resumed before the workers stop (unless the pool is closed
  or dropped while nothing uses it, in which case the server still reaches `Stopped`, or its
  worker dies), and holds none while it is polled anywhere else: a future that is kept but no
  longer polled must not keep the pool alive. `follow_shutdown_caller` decides this before every
  poll, since a future can be handed to another task between polls, under the lifecycle lock in
  which `finish_shutdown` takes the server's pool handle and publishes `Stopped`. The lease
  comes from the pool (`WorkerPool::lease_on_worker`, which also works on a closed pool until
  the workers are told to stop), not from the server's lease: an idle server has none to share,
  and may be running by the time the same poll shuts it down.
- The runtime that started the server must outlive it. If it is dropped first, the supervisor's
  `Orphaned` guard cancels the server's shutdown token, so sessions on workers close instead of
  keeping the server and the pool alive; a later `shutdown()` still reaches `Stopped`. The guard
  is built before the supervisor is spawned and moved into it, so it also fires for a supervisor
  that is dropped before its first poll.

### Trait pattern

Public extension traits use `impl Future` return types (async-fn-in-trait style):
`PackageHandler`, `Middleware`, `StreamLayer`, `Listener`, `AsyncCommand`, `CommandFilter`,
`SessionState`, `Connector`, `ProxyConnector`, `WebSocketCommand`, `JsonCommand`. Each one that is
stored as a trait object has a `pub(crate) Dyn*` twin returning `BoxFuture` with a blanket impl
(`DynMiddleware`, `DynStreamLayer`, `DynListener`, `DynPackageHandler`, `DynConnector`). Adding a
method to the public trait means adding it to the twin too. `ProxyConnector` has no twin: a blanket
impl makes every `ProxyConnector` a `Connector`. `ConnectorChain` and `ClientBuilder` store
connectors as `Arc<dyn DynConnector>` and both walk them with `connector::connect_through`; inside
the crate, call `Connector::connect(&x, ..)` / `DynConnector::connect(x, ..)` in full, since both
traits name the method `connect`.

### Protocol switching

`PipelineFilter::next_filter` is called after every `filter` call; returning a filter replaces
the connection's filter (`PipelineFilterExt::then_switch_to` wraps this). WebSocket relies on it:
`HeadFilter` parses the HTTP head, then switches to `FrameFilter`. Server and client share these
filters through `Role`.

### WebSocket on top of the core

`WebSocketBuilder::build` composes
`Server::builder(HeadFilter).session_with(WebSocketState::new(user_state)).require_handshake()`
and installs a `PackageHandler` whose `handle` turns `WebSocketPackage`s (handshake, message,
ping, close, violation) into handler calls, and whose `closing` hook sends the close frame with
`Session::send_last`. `WebSocketState<S>` wraps the user's state; `WebSocketSession<S>` wraps
`Session<WebSocketState<S>>` and derefs to `S`. `WebSocketCommand`s are adapted to `AsyncCommand`
so the core `Commands` dispatcher is reused. With the `deflate` feature off, `deflate.rs` defines
the same type names as empty enums so the rest of the crate needs no `cfg`s. Message sends take
the per-connection `sending` read-write lock (fragmented sending holds it for writing, plain
sends for reading), so a `FragmentWriter` is never interleaved with another message while plain
sends do not wait for each other; control frames bypass it.

### Client

`ClientBuilder` holds a filter factory and a `Connector` chain: the first connector
(`TcpConnector` or a proxy) opens the stream, later ones (`TlsConnector`, `GzipConnector`,
custom) wrap it. `connect` walks them with the same `connect_through` that `ConnectorChain` uses
(SuperSocket's `ConnectorBase` + `BuildConnectors`); the chain is itself a `Connector`, so
`ProxyConnector::create_default_connector` can return one. Proxy connectors mirror SuperSocket's
`SuperSocket.Client.Proxy`: each implements `ProxyConnector` (`ProxyConnectorBase`), whose blanket
`Connector` impl runs `validate_target` (no dial for a target the protocol cannot carry), opens
the connection to the proxy and calls `connect_proxy`; the handshake runs on a `ProxyConnection`
(one `PackageReader` whose filter switches per step via `next_filter`), and `detach` pushes
leftover bytes back with `Rewind`. The client reuses `PackageReader` and `SendQueue`, so package limits, batching and
back-pressure behave like a server session.

### Configuration

With the `config` feature, `ServerOptions::load` reads TOML or JSON by extension, then applies
`SUPERSOCKET__FIELD__0__SUBFIELD` environment overrides. `lenient.rs` holds the serde
deserializers that accept numbers as strings and durations as `"30s"`. `TlsOptions::config`
(a rustls `ServerConfig`) is never read from files.

`Bootstrap::load_default` reads `servers.json` from the working directory. `Bootstrap::load`
accepts an explicit TOML or JSON file. `bootstrap/host.rs` reconciles named servers, keeping
unchanged instances alive. `server/hosted.rs` hands bound TCP and Unix listeners to replacements.
Only the active generation accepts connections until replacement startup hooks finish.
On replacement, old instances stop accepting and serve existing connections until they drain.
`server/admission.rs` shares committed options, connection counts and session IDs across replacements.
Publish settings only after a successful file commit. Retained sessions observe them through
`ServerInfo::current_options` and a watch channel. Keep watch borrows out of callbacks and awaits.
The original `ServerInfo::options` describes the instance at construction. The connection
tracker includes handshakes and close callbacks. The idle scanner runs separately until shutdown.
Wait for obsolete listening sockets to be released, without waiting for established connections.
Explicit removal and shutdown include every draining instance of that service.
For runtime additions, edits and removals, `config/edit.rs` edits the original entries before
environment overrides. `ServerHost::update` compares the effective options before and after the
callback and applies only changed fields to the raw entry, including nested listener fields.
`config/write.rs` prepares a sibling file and checks for conflicting edits before
replacement. Commit that file and publish the new instance list without an intervening await.

### Fuzzing hooks

`supersocket-server/src/fuzzing.rs` and `supersocket-websocket/src/fuzzing.rs` expose crate
internals to the targets in `fuzz/fuzz_targets/`. They compile only under `--cfg fuzzing`
(declared in `[workspace.lints.rust] unexpected_cfgs`).

## Conventions

- Workspace lints: `missing_docs = "warn"`, `unsafe_code = "forbid"`, `clippy::all = "warn"`,
  and CI runs clippy and rustdoc with `-D warnings`. Every `pub` item needs a doc comment and
  intra-doc links must resolve.
- Every feature must compile alone and with none enabled (`cargo hack`). Gate optional code
  with `#[cfg(feature = "...")]`.
- Formatting: `rustfmt.toml` keeps `if`/`else` and `let ... else` blocks on several lines. rustfmt
  does not check blank lines, so in new or rewritten code separate paragraphs by hand: after a
  block's `}` (unless the next line is `}`, `else` or a match arm), between the phases of a function
  (validate, prepare, run, finish), above a standalone comment that is not first in its block, and
  between arrange, act and assert in tests. No blank line between a variable and the `if` that
  checks it, inside a run of similar assignments, or between a comment and its code. Do not
  reformat existing code only for this.
- Stay within Rust 1.85 (`deny.toml` ignores a `time` advisory because the fix needs 1.88).
  Async closures (`async |session, package| { .. }`) are used throughout.
- Integration tests mostly use `#[tokio::test(flavor = "multi_thread", worker_threads = 4)]`;
  use it for anything that exercises concurrency. They share the helpers in
  `crates/supersocket/tests/common/`: `start(builder)` binds `127.0.0.1:0`,
  `Client` reads lines with a 5 s timeout, `Stall` is a stream that never drains (deterministic
  back-pressure instead of relying on OS socket buffers), `track_close_reasons` reports
  `CloseReason`s. A new test file that needs optional features gets a `[[test]]` entry with
  `required-features`.
- Unit tests with heavy scaffolding may live in a sibling file included with `#[path]`
  (`supersocket-websocket/src/client_close_tests.rs`).
- `README.md` and `README.CN.md` are translations of each other and must stay in sync.
  `CHANGELOG.md` follows Keep a Changelog with an `[Unreleased]` section.
- Commits follow Conventional Commits with a scope (`feat(websocket): …`, `perf(proto): …`);
  recent subjects are written in Chinese.
