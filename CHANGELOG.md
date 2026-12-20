# Changelog

Notable changes to supersocket-rs are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Command discovery (feature `command-discovery`)

- Stack `#[command_filter(expr)]` attributes on a `#[command]` struct, including JSON and
  WebSocket commands. Filters enter in declaration order and exit in reverse order. An existing
  `filter = expr` runs as the outermost per-command filter.

### KCP (`supersocket-kcp`, feature `kcp`)

- `KcpConnector::connect` now returns `TimedOut` when the handshake timeout budget is exhausted
  across resolved addresses in `KcpHandshake::Standard` mode, and `KcpStream::client` /
  `KcpConnector` size their UDP receive buffers to `config.receive_limit() + 1` on Unix (or
  `65_536` on Windows) instead of allocating 64 KiB per connection.

- In SuperSocket mode the listener derives each conversation ID from the client's address and a
  per-listener key, follows the hello reply with a KCP window probe, and creates the session
  only when the first data or a window size with that ID arrives from the same address. A window
  probe opens nothing, so neither a hello from a forged address nor a UDP echo service at that
  address opens a session, short of guessing the 32-bit ID: an address has 8 valid IDs at a time,
  so a blind guess succeeds with a probability of 8 in 2^32 per datagram. Hellos wait for
  `accept` in a queue bounded by
  `max_pending_connections`. The ID of a closed session is neither accepted nor assigned again
  while it could still be valid, so its late packets cannot reopen it. An address gets at most
  four IDs in each period of `handshake_timeout`, including those of recently closed sessions,
  so a client bound to a fixed local port that reconnects more often waits for the next period
  and may time out. Standard KCP still cannot verify source addresses, and neither mode
  authenticates or encrypts.
- `accept` repeats the window probe that follows a hello reply after a quarter, a half and three
  quarters of `handshake_timeout`, each time only while the reply is younger than
  `handshake_timeout` and its ID is unused, so each hello gets at most five 24-byte datagrams. A
  retried hello does not repeat the probes of its ID twice, and at most
  `max_pending_connections` replies have their probes repeated at a time: while that many do,
  new replies get only their first probe. A reply keeps its place for three quarters of
  `handshake_timeout` unless its client uses the ID, so hellos that never confirm their IDs, as
  forged ones do not, fill the places at `max_pending_connections` per three quarters of
  `handshake_timeout`, which is about 17 per second with the defaults (64 in 3.75 s). Past that
  rate, a client that relies on the probes to confirm its ID, such as one whose protocol waits
  for the server, a .NET client or a 0.1.0-preview.1 client that sends nothing first, loses its
  tolerance of lost datagrams. `KcpConnector` confirms its ID on its own.
- In SuperSocket mode `KcpConnector` confirms the assigned ID with a window size and a window
  probe every 250 ms until the server's KCP engine answers, so `connect` takes one round trip
  more than the hello. It returns once the server has accepted the session, and fails with
  `TimedOut` otherwise. A server at `max_connections` can hold one accepted session until a slot
  frees, so its `on_connected` may run later. Other clients confirm the ID when they send data
  or when their KCP engine answers one of the probes. A client whose protocol waits for the
  server counts itself connected once it has the reply, so if its engine misses every probe, its
  session never opens: such protocols should let the client send first or use an application
  timeout.
- In SuperSocket mode a session that waited in the listener for `accept`, for example while the
  server was at `max_connections`, no longer expires by age: its client may have given up, or may
  still be there. `accept` returns a session at once if it opened during the `accept` call, or less
  than 100 ms before the call started, however late the task that polls it wakes up. It sends any
  other session a window probe and returns it once a datagram other than a window probe arrives for
  it, which a waiting `KcpConnector` sends every 250 ms and any KCP engine sends in answer to the
  probe, if that datagram arrived during the call or less than 100 ms before it started. An older
  one may be from a client that has given up since, so the check starts over. The probe is repeated
  halfway, and a session whose client stays silent for half of `handshake_timeout` after the repeat
  is dropped and its ID retired, which is `handshake_timeout` after the check started unless
  `accept` was not polled when the repeat came due. So a client that gave up does not become a
  session that runs `on_connected` and holds a connection slot until its keep-alive expires. At most
  `max_pending_connections` sessions are checked at a time. A session that waited while all are
  taken is dropped and its ID retired: its client's `connect` fails with `TimedOut`, and a client
  that reconnects from a fixed local port may have to wait for the next period of
  `handshake_timeout`. This happens in particular after a long pause in calling `accept`, as while a
  server at `max_connections` waits for long sessions to end, because the checks of clients that
  stayed silent through the pause then keep their places for half of `handshake_timeout` after
  `accept` resumes. `accept` keeps answering hellos and returns sessions that did not wait
  meanwhile. This covers the sessions that wait in the listener only. The server calls `accept`
  before it waits for a connection slot, so the one session that it holds meanwhile is not checked
  again: if its client gives up, it still runs `on_connected` and holds the slot until its
  keep-alive expires, as before.
- A handshake reply that cannot be sent to one peer no longer fails `accept` and pauses
  accepting for 100 ms. Datagrams from port 0 or from unspecified, multicast or broadcast
  addresses are dropped.
- The receive task no longer backs off for reports of ICMP errors for earlier sends
  (`ConnectionReset`, `ConnectionRefused`, `HostUnreachable` and `NetworkUnreachable`). On
  Windows, each probe to a client that is gone draws one, and a burst of them paused receiving
  for up to 100 ms per report after the first few. Other transient errors still back off, and so
  do reports after 1,024 of them in a row without a datagram.

### QUIC (`supersocket-quic`, feature `quic`)

- `QuicConnector` (and its clones) now caches its built `quinn::ClientConfig` across dials,
  avoiding per-connection `rustls::ClientConfig` reconstruction and preserving QUIC address
  validation tokens (`NEW_TOKEN`) across connections.

- Once at least half of `max_concurrent_handshakes` are in flight, `QuicListener` answers Initial
  packets without an address validation token with a QUIC Retry packet, so handshakes from forged
  source addresses hold at most half of the handshake permits, rounded up.
- `QuicServerConfig::max_concurrent_connections` optionally limits the connections served at
  once, including connections that never open a stream and so create no session. Once at least
  half of them are in use, Initial packets without a token get a Retry packet as well.
- While the `max_pending_streams` backlog is full, streams of a closed connection wait for room
  for at most `handshake_timeout`. Then they are dropped with the data sent on them, instead of
  keeping the closed connection alive until there is room.
- `receive_window` on `QuicServerConfig` and `QuicClientConfig` bounds the bytes a peer may send
  on one connection before they are read. It defaults to 10 000 000 bytes on both ends instead
  of quinn's unbounded window.
- Neither end accepts QUIC DATAGRAM frames any more, since nothing reads them.
- `QuicClientConfig::max_concurrent_bidi_streams` defaults to 0 instead of 100 and accepts 0, so
  a server can no longer open streams that the client never reads.
- A quinn config passed to `with_quinn` keeps its own transport settings, so these transport
  defaults do not apply to it.

## [0.1.0-preview.1] - 2026-12-17

The first preview release on crates.io. The API may still change between previews.

### Server (`supersocket-server`, `supersocket-proto`, `supersocket-connection`)

- Read the first recorded close reason through `Session::close_reason` and server state
  through `ServerInfo::status`. Capture request metadata for errors with `on_error_with_context`.
- Register asynchronous startup and shutdown callbacks. `start_async` waits for startup
  callbacks and concurrent shutdown callers share the same cleanup.
- `listener_factory_with` supplies final server options and listener-specific I/O settings.
- The optional `command-discovery` feature adds `#[command]`, `discover()` and `discover_group()`
  for typed command registration at startup, including JSON and WebSocket commands.
- Command filters can pair per-invocation context with a result. Multi-stage filters can
  share a partial package across reads and advance through bounded decoding steps.
- `FilterFactory` and `Server::builder_with_context` can select a filter using connection
  metadata and session state. Replacement filters receive the same state on protocol switches.
- `ConnectionFactory` supplies independent reader and writer halves after stream setup.
  `listen_with` and `configure_listeners` allow listener-specific layers and factory overrides.
- A custom `SessionStore` can back the session container. Connected sessions can bind
  application keys for lookup independently of their server-assigned IDs.
- `PackageHandlingScheduler` controls application work across sessions within the existing
  per-session limits and timeouts. Closing a session cancels queued work and blocked error callbacks.
- Pipeline filters: lines, terminators, fixed size, fixed header with a length field, begin and
  end marks, and transparent; filters can switch mid-stream. Decoders may hold state.
  `CodecFilter` runs `tokio_util::codec` decoders (feature `codec`), including `decode_eof`.
  Custom filters can return final packages through `PipelineFilter::filter_eof`.
- Sessions with typed state, created with `Default` or from the connection, extensions, batched
  writes with back-pressure, `try_send` for broadcasts, and no buffers while idle.
- Commands dispatched by key with command filters; middleware; serial or concurrent package
  handling with a handling timeout; an error handler; panic containment.
- `PackageHandler` for handlers that are types, with a `closing` hook; sessions that must
  complete a handshake before they count as connected.
- `StreamLayer` wraps connections, with gzip built in (feature `gzip`); connections from any
  transport through `serve_connection`.
- An accept hook before TLS, `max_connections`, one `handshake_timeout` for setting up a
  connection, `stop_accepting` for draining, and `run_until`.
- TLS listeners with client certificates and custom rustls configurations (feature `tls`);
  PROXY protocol v1 and v2; TCP keepalive and socket buffer sizes per listener.
- Configuration from TOML or JSON files with environment overrides (feature `config`).
  `Bootstrap` starts named instances from one file and returns a `ServerHost` for typed
  session access, draining and shutdown of individual servers or the whole group. A failed
  startup shuts down the instances already started.
  `Bootstrap::load_default` reads `servers.json` from the working directory. Hosts watch JSON
  and TOML files and support explicit `reload`. Runtime `add`,
  `update` and `remove` operations save to the original file before returning. Use `update` to
  change options, rename an instance or switch its registered type in one operation.
  Updates and same-name reloads apply new read, scheduling, write and timeout settings to
  existing connections while preserving their transport and handlers. Use
  `ServerInfo::current_options` to read the latest committed settings.
  Earlier instances drain automatically and share the current connection limit.
  Use `HostedServer::draining` to access their sessions.
  `get` and `servers` now return owned handles to keep lookups valid across updates.
- Little work per package: the handling timeout only sets up a timer once a handler actually
  waits, serial handling does not touch the task set of concurrent handling, and a send batch
  starts with room for several small messages instead of growing a few bytes at a time.
  Terminators and marks are searched with `memchr`.
- Unix domain socket listeners with `ListenOptions::unix` and `listen_unix`, also from config
  files, and the `Listener` trait with `ServerBuilder::listener` for transports of your own,
  served within the connection limit and stopped by `stop_accepting`. `Server::start` reports
  where every listener listens as a `ListenAddr`. A Unix socket file that another process still
  serves is not taken over.
- `Session::detach` hands a connection over to another protocol or server, closing the session
  with `CloseReason::Detached`.
- `Session::send_with`, `try_send_with` and the `send_fmt!` macro encode straight into the send
  buffer; `send_package` uses it.
- `ServerStatus` and `SessionStatus`, through `Server::status` and `Session::status`.
- The idle session timeout counts sends as activity too, so a session that only pushes data,
  such as a Server-Sent Events stream, is not idle; `Session::last_received_time` and
  `last_sent_time` tell the two apart.
- `ServerBuilder::commands_with` dispatches packages of any type to commands through a mapper,
  and with feature `json`, `JsonCommand` wrapped in `Json` runs commands whose body is JSON.
- `CommandPackage::from_line` accepts text that is already valid UTF-8. The built-in line filters
  decode directly from the input slice. Commands without global filters return their own future
  to the server, which still enforces the handling deadline and catches panics.
- Consecutive ready reads reuse small buffers. Idle readers release them. The send queue wakes
  the writer once per batch and wakes blocked senders when capacity becomes available.
- `Rewind` releases its read-ahead buffer as soon as the prefix is empty.
- A panic while constructing the closing callback no longer skips session cleanup. A panicking
  transport writer closes the session and wakes blocked senders.
- Configuration uses `awhile` for duration strings and rejects overflowing values. JSON support
  requires `serde_json` 1.0.157 or later.
- `ServerStatus::Starting` separates startup from admission. Shutdown waits for startup rollback,
  and session closure interrupts blocked connection callbacks. Timeout validation rejects
  deadlines outside the clock's range.
- Rejected sessions close their send queue before middleware rollback. Stopping acceptance
  discards connections returned during cancellation. Shutdown cancels pending PROXY and TLS
  handshakes.
- Session queries run predicates outside store locks. Empty sends no longer reset idle time.
- Concurrent sessions wait for capacity before decoding the next package, preserving unread
  bytes on detach. Transport read panics follow the normal session cleanup path.
- Session closure cancels a blocked error callback. A successful detach immediately rejects
  new and waiting sends while the writer drains previously accepted data.
- `ServerBuilder::listener_factory` accepts a `ListenerFactory` or closure, binds at startup
  and releases newly bound listeners on rollback. Pre-bound listeners remain available for retry.

- Error callbacks that suspend have a separate package handling timeout. Concurrent
  error replies no longer hold up session cleanup after EOF. Closing during registration
  prevents buffered handshake packages from reaching the handler.
- Unix listener cleanup checks that the path still identifies its own socket. An extension
  callback panic leaves the session map usable. Formatting a busy send queue never waits.
- `ListenOptions::reuse_port` sets `SO_REUSEPORT` on Unix (except Solaris, illumos, Cygwin and
  NuttX), so several servers, such as one per current-thread runtime, can share a TCP port.
- Fewer clock reads per request: a serially handled package's handling deadline reuses the
  timestamp of the read that delivered it (and synchronous handler sends reuse it too), and the
  writer starts the send timeout only when a write has to wait.
- `SendQueue::writer` exposes `QueueWriter` and `InlineSendGuard` for draining outbound batches
  inline on a connection's task. Server sessions now drive reads and writes on one monomorphic
  task instead of spawning a separate writer task, recycle thread-local read and send buffers
  while leaving idle connections at zero buffer capacity, check `Session::is_closed` and
  `Session::status` without locking `CancellationToken`, scan lines and command keys directly with
  `memchr`, and use flat slice lookup when at most eight commands are registered.
- `handshake_timeout` now starts as soon as a connection is admitted and before its task is
  dispatched, so queue wait before the first poll counts toward the limit; expired deadlines
  never produce a session, with or without middleware.
- `WorkerPool` (with `WorkerPoolBuilder` and `WorkerPoolError`) runs a configurable number of
  dedicated OS threads, each driving its own `current_thread` Tokio runtime
  (`supersocket-worker-<index>` by default), with `close`, `shutdown`, `is_failed` and `failed`
  lifecycle management. A busy worker checks its global queue every 8 tasks rather than the 31
  of Tokio's `current_thread` runtime, so sessions woken from other workers (sends and
  broadcasts) and connections handed over by the accept loop do not wait behind a long run of
  the worker's own tasks.
- `ServerBuilder::worker_pool` assigns connections accepted by built-in TCP and Unix listeners
  (including TLS, PROXY protocol, stream layers and connection factories) round-robin to the
  pool's workers while keeping one `SessionContainer`, `max_connections`, session IDs and
  shutdown per server; custom `Listener`s and `Server::serve_connection*` stay on the caller's
  runtime. Several servers may share a pool; started servers and detached connections
  (`Session::detach`) keep it alive without closing it, `Server::start` fails with the new
  `Error::WorkerPool` on a closed or failed pool, and an unexpected worker exit shuts down every
  server using the pool.

### UDP (`supersocket-udp`, feature `udp`)

- Opt in to separate outbound datagrams with `preserve_datagram_boundaries`. Custom
  routing can await a lookup before selecting the session key.
- `UdpListener::expose_key` optionally forwards the routing key to the connection metadata.
- `listen_udp` registers a `UdpListenerFactory` for deferred binding.
- `UdpListener` serves datagrams as sessions, keyed by a `SessionKey`, by default the peer's
  address; one socket, a virtual connection per session. A receive task of its own keeps the
  sessions going while the server waits for a connection slot, replies follow a peer that moved,
  and replies larger than `max_send_size` go out as several datagrams.
- Busy sessions drop datagrams before copying. Each blocked writer waits independently on the
  shared socket. Existing sessions keep receiving after `Server::stop_accepting`.
- A panic while selecting, cloning, hashing or comparing a session key drops the affected
  datagram. Receive buffers and channel capacities are clamped to supported limits.
  When the receive task
  exits, existing streams can drain queued datagrams and then observe EOF.
- The UDP listener keeps existing sessions and accepts new peers after transient receive
  errors. It retries once immediately and backs off on consecutive errors.
- On Windows, datagrams exceeding a smaller configured limit are truncated before routing
  without ending the receive task.

### KCP (`supersocket-kcp`, feature `kcp`)

- `KcpConnector::connect` now returns `TimedOut` when the handshake timeout budget is exhausted
  across resolved addresses in `KcpHandshake::Standard` mode, and `KcpStream::client` /
  `KcpConnector` size their UDP receive buffers to `config.receive_limit() + 1` on Unix (or
  `65_536` on Windows) instead of allocating 64 KiB per connection.

- `listen_kcp`, `KcpListenerFactory` and `KcpListener` serve reliable streams over UDP.
  Sessions have bounded queues, independent retransmission and keep-alive timers, and can drain
  after `stop_accepting`. Standard KCP and the .NET SuperSocket.Kcp hello are supported.
  The shared socket retries transient receive errors with the same backoff as UDP.
- `KcpConnector` opens KCP streams with the `client` feature. See the `kcp_echo_server`
  and `kcp_echo_client` examples.

### QUIC (`supersocket-quic`, feature `quic`)

- `QuicConnector` (and its clones) now caches its built `quinn::ClientConfig` across dials,
  avoiding per-connection `rustls::ClientConfig` reconstruction and preserving QUIC address
  validation tokens (`NEW_TOKEN`) across connections.

- `listen_quic`, `QuicListenerFactory` and `QuicListener` serve QUIC over UDP with TLS 1.3
  (`quinn` and `rustls`), turning each client-initiated bidirectional stream into a `Session`
  and reporting `ListenAddr::Other("quic://...")`. `QuicServerConfig` supports PEM/DER
  certificates, optional mutual TLS, ALPN, transport keep-alive/idle timeouts and bounded
  handshake and pending-stream queues; active streams drain after `stop_accepting` and closing
  waits up to `close_timeout` for final stream acknowledgements.
- `QuicInfo` and `QuicInfoExt` (`session.quic_info()` and `connection_info.quic_info()`) expose
  the QUIC connection ID, stream ID, negotiated ALPN protocol, SNI server name and peer
  certificates, with `Session::is_secure` reporting `true`.
- With the `client` feature, `QuicClientConfig` and `QuicConnector` open QUIC streams for
  `EasyClient::builder(...).transport(...)`, and `QuicConnector::connect_connection` returns a
  cloneable `QuicConnection` (`Connector`) that multiplexes multiple `EasyClient` streams over
  a single QUIC connection without head-of-line blocking across streams. See the
  `quic_echo_server` and `quic_echo_client` examples.

### HTTP (`supersocket-http`, feature `http`)

- Start a streaming response with an explicit end and prepare an SSE writer
  independently from sending its initial headers.
- `HttpFilter` cuts connections into `HttpRequest`s with keep-alive and chunked bodies, and
  rejects requests with ambiguous body framing (RFC 9112); `HttpResponse` with
  `HttpSessionExt::respond`, which also tells HTTP/1.0 clients when a connection is kept; and
  Server-Sent Events through `SseWriter`, with a heartbeat while nothing else is sent.
- HTTP request fields share one text buffer. Chunk lines resume scanning at the first unread
  byte, and SSE output copies whole fields before replacing embedded line breaks.
- `HttpResponse` writes header names and values directly into the output buffer.
- Empty body framing fields are rejected, including an empty transfer encoding alongside a length.
- A 204 response omits the body and any Content-Length or Transfer-Encoding fields.
- Fixed-length responses use the actual body length and keep-alive decision. Responses to
  HEAD omit the payload. SSE detection reads all Accept fields and a zero heartbeat interval
  disables heartbeats. SSE stops subsequent HTTP request dispatch on the connection.
  Setting `Content-Type` replaces the previous value without affecting repeatable fields.

### Client (`supersocket-client`)

- Inspect client termination causes, bind an outbound encoder to a reusable sender
  and exchange plain UDP datagrams through `UdpClient`.
- `ClientBuilder::transport` selects a custom opener before the connector layers.
  Combining it with `proxy` fails before dialing.
- `EasyClient` with reusable builders and connector chains: TCP, TLS, HTTP CONNECT, SOCKS4 and
  SOCKS5 proxies (feature `proxy`), and gzip; receiving by pulling or through a handler.
- Send encoders can inspect the closed state or request closure without locking the queue
  twice. A zero receive buffer size uses the default for partial packages.
- Proxy connectors laid out like SuperSocket's: `HttpConnector`, `Socks4Connector` and
  `Socks5Connector` implement `ProxyConnector` (SuperSocket's `ProxyConnectorBase`), which opens
  the connection to the proxy and leaves the handshake to `connect_proxy`; handshakes run on a
  `ProxyConnection` that cuts replies with pipeline filters and detaches the connection at the
  end. SOCKS5 follows the method the proxy chose, also when it skips the offered authentication.
  `validate_target` refuses a target the protocol cannot carry before the proxy is dialed, and
  `ProxyConnection::receive_step` rejects data a proxy sends ahead of the next request.
  `PackageReader::get_mut` writes to the stream between packages, `buffered` shows what is read
  ahead.
- `ConnectorChain` runs connectors one after another as one `Connector`, like SuperSocket's
  `ConnectorBase` and `BuildConnectors`; `ClientBuilder` connects the same way, and a
  `ProxyConnector` can return one from `create_default_connector` to reach a proxy through TLS.
- `ClientSender::send_with`, `try_send_with` and `send_fmt`.
- Proxy connectors validate the destination before dialing without building the request twice.
- `ClientSender::start_close` starts draining without waiting. Writer failure or cancellation
  stops new sends and wakes blocked senders before reporting the connection closed.

### WebSocket (`supersocket-websocket`)

- Register listener factories, inspect server status and apply filters per command.
- Negotiate custom extensions and attach already upgraded transports.
- The builder accepts custom connection setup, session storage and message scheduling.
  Control frames and incomplete fragments bypass application scheduling.
- Server and client for RFC 6455 on the same core: subprotocols, handshake validation with
  custom response headers, pings with a pong timeout, and the closing handshake; interoperability
  tested against tungstenite.
- Per-message compression (RFC 7692 `permessage-deflate`) for the server and the client, feature
  `deflate`: pooled compressors and no compression state per connection by default.
- Commands for WebSocket messages (`WebSocketCommand`, `commands`) and handlers per subprotocol
  (`subprotocol`), like SuperSocket's `UseCommand` and `UseWebSocketMessageHandler(protocol, ..)`;
  with feature `json`, `JsonWebSocketCommand` for messages whose body is JSON.
- Sending a message in fragments with `send_fragmented`, on the server and the client.
  Closing wakes waiting senders and rejects new fragment writers. Public sends require
  a successful handshake. Keepalive settings are validated before the server starts.
- WebSocket clients mask small frames directly in the send queue. Payloads of 4 KiB or more
  are masked before taking the queue lock. The receiver reuses complete payloads and allocates
  the compression window scratch buffer only when needed.
- Cancelling a client receive preserves a pending Pong. If a dropped fragment writer cannot
  enqueue its final frame, the client starts closing the transport.

### Benchmarks (`tools/bench`, `examples/bench_pipeline`)

- Set `BENCH_STALL=1` on `bench_pipeline` and `pipeline mixed` to trace scheduling gaps, slow
  echoes and broadcasts. Run comparisons with `bench_stall.sh` and correlate the traces with
  `analyze_stall.py`.
- `bench_pipeline` has a thread-per-core mode, `BENCH_RUNTIME=percore`, with a current-thread
  runtime and a server on each thread sharing the port, and takes Tokio runtime settings from
  `RT_*` variables. Built with `--cfg tokio_unstable`, it can print the scheduler's counters.
- `raw_server` serves the same protocol directly on Tokio, as a baseline without the framework.
- `tools/bench/README.md` compares the default runtime, a thread per core and smaller I/O batches
  with .NET SuperSocket from 1,000 to 10,000 connections, and shows that
  `global_queue_interval(1)` starves connections.
- `pipeline` reports a latency histogram, the mean and more percentiles, and how evenly the
  connections were served. Built with `--cfg tokio_unstable`, it can add the scheduler counters
  of its own runtime, and with the `schedule-latency` feature how long its tasks waited to be
  polled.
- `bench_pipeline` adds `RELAY` and `BROADCAST` (`locked` and `snapshot`, with `NAME` binding
  keys via `Session::bind_key`) and `BENCH_RUNTIME=dedicated`, which runs one server backed by a
  `WorkerPool` and one shared `SessionContainer` (with `BENCH_HANDOFF=enter|reregister` and
  worker-side `RT_EVENT_INTERVAL` / `RT_GLOBAL_QUEUE_INTERVAL`).
- `pipeline` adds the `mixed` subcommand to measure local `ECHO`, cross-session `RELAY`,
  `BROADCAST` fan-out (`locked` vs `snapshot`), local latency during broadcast bursts, connection
  churn and per-connection fairness in one JSON report.
- `tools/bench/README.md` adds measurements of the dedicated worker pool at 1,000, 5,000 and
  10,000 connections next to the default runtime, a thread per core and .NET SuperSocket, and of
  the mixed workload: both broadcast modes, the workers' `global_queue_interval` and both socket
  hand-offs. It traces the pool's occasional 40–80 ms waits during broadcasts to the workers'
  global queue, which is why a worker checks that queue every 8 tasks.
