# supersocket-rs

[中文](README.CN.md) | [Changelog](CHANGELOG.md)

A socket server framework for Rust on [tokio](https://tokio.rs), inspired by
[SuperSocket](https://github.com/kerryjiang/SuperSocket) for .NET.

You describe how bytes become packages and what to do with each package; supersocket-rs takes
care of accepting connections, buffering, framing, sessions, timeouts, TLS and graceful shutdown.

```rust
use supersocket::prelude::*;

#[tokio::main]
async fn main() -> Result<(), supersocket::Error> {
    Server::builder(LineFilter::default)
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .listen("0.0.0.0:4040")
        .build()?
        .run()
        .await
}
```

> **Status:** preview. Preview releases are on crates.io; the API may still change between them.
> Requires Rust 1.85+ (edition 2024). The workspace enforces `unsafe_code = "forbid"` in
> `[workspace.lints.rust]`.

## Table of Contents

- [Features](#features)
- [Getting Started](#getting-started)
  - [Installation](#installation)
  - [Feature Flags](#feature-flags)
  - [Running the Examples](#running-the-examples)
- [Architecture and Workspace](#architecture-and-workspace)
  - [Connection Lifecycle](#connection-lifecycle)
  - [Workspace Crates](#workspace-crates)
- [Core Server Guide](#core-server-guide)
  - [Pipeline Filters](#pipeline-filters)
  - [Sessions](#sessions)
  - [Commands and Filters](#commands-and-filters)
  - [Middleware](#middleware)
  - [Walkthrough: Sessions, Commands and Middleware](#walkthrough-sessions-commands-and-middleware)
  - [Package Handling, Errors, Timeouts and Scheduling](#package-handling-errors-timeouts-and-scheduling)
  - [Server Lifecycle, Limits and Shutdown](#server-lifecycle-limits-and-shutdown)
- [Transports, Security and Stream Layers](#transports-security-and-stream-layers)
  - [TLS](#tls)
  - [PROXY Protocol and TCP Socket Tuning](#proxy-protocol-and-tcp-socket-tuning)
  - [Unix Sockets, Custom Listeners and Stream Layers](#unix-sockets-custom-listeners-and-stream-layers)
  - [UDP](#udp)
  - [KCP](#kcp)
  - [QUIC](#quic)
- [Application Protocols](#application-protocols)
  - [WebSocket](#websocket)
  - [HTTP/1.1 and Server-Sent Events](#http11-and-server-sent-events)
- [Client](#client)
  - [EasyClient](#easyclient)
  - [Connector Chains, Proxies and Custom Transports](#connector-chains-proxies-and-custom-transports)
  - [UDP Client](#udp-client)
- [Configuration and Multi-Server Hosting](#configuration-and-multi-server-hosting)
  - [Loading ServerOptions](#loading-serveroptions)
  - [Multi-Server Bootstrap](#multi-server-bootstrap)
  - [Hot Reload and Persistent Runtime Changes](#hot-reload-and-persistent-runtime-changes)
- [Performance and Tuning](#performance-and-tuning)
  - [Dedicated Worker Pool](#dedicated-worker-pool)
- [Roadmap](#roadmap)
- [License](#license)

## Features

**Core Server & Framing**

- **Pipeline filters** cut byte streams into packages: lines, terminators, fixed size, fixed
  header with a length field, begin/end marks, transparent passthrough, multi-stage
  `PackagePartsFilter`, any `tokio_util::codec::Decoder` via `CodecFilter`, or your own. Filters
  can switch the connection to another filter mid-stream, or be selected per connection through
  `Server::builder_with_context` and `FilterFactory`.
- **Sessions** are lightweight, cloneable handles you can send from across tasks without
  interleaving. Attach typed per-session `SessionState`, arbitrary `Extensions`, shared services
  via `.service(T)`, custom `SessionStore` implementations, and application key binding
  (`bind_key` / `get_by_key`).
- **Commands** dispatch keyed packages with before/after `CommandFilter`s, per-invocation
  `CommandContextFilter`s, arbitrary package mapping (`commands_with`), JSON-bodied commands
  (`json`), and attribute-based `#[command]` discovery and grouping (`command-discovery`).
- **Middleware** observes server and session lifecycle events in deterministic order and can
  reject incoming connections before they join the session container.
- **Package handling & resilience**: serial or concurrent per-session handling, cross-session
  `PackageHandlingScheduler`, per-package/idle/handshake/send/close timeouts, `on_error` and
  `on_error_with_context`, and panic containment across all user callbacks so a panic never
  crashes the server.
- **High-efficiency I/O**: single-task inline batched writes with back-pressure and optional send
  timeout, direct buffer encoding (`send_with`, `send_fmt!`, `send_vectored`), thread-local
  buffer recycling, zero buffers held on idle sessions, and zero `unsafe` code across the
  workspace (`unsafe_code = "forbid"`).

**Transports, Security & Stream Layers**

- **TLS & proxy awareness**: TLS and mutual TLS via `rustls` (`tls`), PROXY protocol v1 and v2
  behind load balancers, per-listener TCP keepalive, socket buffer sizes, and `SO_REUSEPORT`
  (`reuse_port`).
- **Extensible transports & stream layers**: Unix domain sockets, custom `Listener` and
  `ListenerFactory`, direct connection handover (`serve_connection`), `session.detach()` for
  protocol handover, `StreamLayer` (including built-in `GzipLayer`), and custom
  `ConnectionFactory`.
- **UDP, KCP & QUIC**: built-in UDP session listener (`udp`), reliable ordered KCP streams over
  UDP with standard or .NET SuperSocket.Kcp hello handshakes (`kcp`), and TLS 1.3 multiplexed
  bidirectional QUIC streams over UDP via `quinn` + `rustls` (`quic`).

**Application Protocols**

- **WebSocket (RFC 6455)** server and client built on the same core: handshake validation,
  subprotocols, commands, fragmented sending, `permessage-deflate` (`deflate`), custom extensions
  (`WebSocketExtensionFactory`), post-upgrade adoption (`serve_upgraded`), and standalone
  `WebSocketCodec` / `WebSocketStream`; tested against `tokio-tungstenite`.
- **HTTP/1.1 (`http`)**: lightweight request filter with keep-alive, chunked bodies, RFC 9112
  framing checks, close-delimited streaming responses (`HttpStreamWriter`), and Server-Sent
  Events (`SseWriter` with idle heartbeat).

**Client**

- **`EasyClient`** modeled on SuperSocket's `EasyClient`: reusable `ClientBuilder`, pull or push
  (`start_receive`) modes, `TypedClientSender`, and composable `Connector` / `ConnectorChain`
  pipelines (TCP, HTTP CONNECT / SOCKS4 / SOCKS5 proxies, TLS, Gzip, or custom `.transport(...)`
  such as KCP or QUIC).
- **`UdpClient`** with `DatagramFilter` (under `client`), plus **`WebSocketClient`**.

**Configuration & Operations**

- **Configuration files & env overrides** (`config`): load `ServerOptions` from TOML or JSON with
  `SUPERSOCKET__*` environment overrides.
- **Multi-server hosting** (`config`): `Bootstrap` and `ServerHost` manage named servers with
  live file hot reload, in-place runtime option updates, graceful draining, and persistent
  `add` / `update` / `remove`.
- **Operations**: `tracing` integration and graceful shutdown on Ctrl+C or SIGTERM
  (`shutdown_signal`).

## Getting Started

### Installation

Only preview releases exist so far. Cargo does not pick pre-release versions on its own, so
name the preview explicitly:

```toml
[dependencies]
supersocket = "0.1.0-preview.1"
# Optional features, e.g.:
# supersocket = { version = "0.1.0-preview.1", features = ["tls", "websocket", "config"] }
# The latest code on main instead:
# supersocket = { git = "https://github.com/interface95/supersocket-rs" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

No features are enabled by default. The core TCP and Unix server, pipeline filters, sessions,
commands, middleware, and PROXY protocol support work without enabling any optional features.

### Feature Flags

| Feature | Implies / Combines With | Description | `prelude` Exports |
|---|---|---|---|
| `tls` | Server TLS; adds `TlsConnector` with `client` and `wss://` with `websocket,client` | TLS and mutual TLS via `rustls` (`TlsInfo`, `TlsOptions::with_config`) | — |
| `config` | — | Load `ServerOptions` from TOML/JSON with env overrides; `Bootstrap` / `ServerHost` hot reload and persistent runtime changes | `Bootstrap`, `ServerConfig` |
| `client` | Enables client APIs on `websocket`, `kcp`, `quic`, `tls`, `gzip` when paired | `EasyClient`, `UdpClient`, `Connector` / `ConnectorChain`, `TypedClientSender` | `EasyClient`, `ClientSender` |
| `proxy` | Implies `client` | `HttpConnector` (CONNECT), `Socks4Connector`, `Socks5Connector`, `ProxyConnector` | *(from `client`)* |
| `websocket` | Pairs with `client`, `tls`, `deflate`, `json`, `command-discovery` | RFC 6455 `WebSocketServer`, subprotocols, commands, custom extensions, `WebSocketUpgrade`, standalone `WebSocketCodec` / `WebSocketStream` | — |
| `deflate` | Implies `websocket` | RFC 7692 `permessage-deflate` (`CompressionOptions`) for server and (with `client`) client | — |
| `gzip` | Adds `GzipConnector` with `client` | Bidirectional gzip stream compression (`GzipLayer`) | — |
| `codec` | — | `CodecFilter` adapting any `tokio_util::codec::Decoder` | — |
| `command-discovery` | Adds `WebSocketCommands::discover*` with `websocket` | `#[command]`, `#[command_filter]`, `Commands::discover`, `Commands::discover_group` | `command`, `command_filter` |
| `json` | Adds `JsonWebSocketCommand` with `websocket` | `JsonCommand` / `Json` for JSON-bodied commands | — |
| `udp` | Server-side only (`UdpClient` uses `client`) | `UdpListener`, `UdpListenerFactory`, `SessionKey`, `RouteResolver` | `UdpServerBuilderExt` |
| `kcp` | Adds `KcpConnector` with `client` | Reliable ordered KCP streams over UDP (`KcpListener`, `KcpConfig`, `KcpHandshake`) | `KcpServerBuilderExt` |
| `quic` | Adds `QuicClientConfig`, `QuicConnector`, `QuicConnection` with `client` (embeds `quinn` + `rustls`; does not require `tls`) | Multiplexed TLS 1.3 QUIC streams over UDP (`QuicListener`, `QuicServerConfig`, `QuicInfoExt`) | `QuicServerBuilderExt` |
| `http` | — | HTTP/1.1 `HttpFilter`, `HttpRequest`, `HttpResponse`, `HttpStreamWriter`, `SseWriter` | — |

### Running the Examples

All runnable examples live in [`crates/supersocket/examples`](crates/supersocket/examples).
Line-based examples (`LineFilter` and `CommandLineFilter`) expect `\r\n` (CRLF) line endings,
for example `printf 'hello\r\n' | nc 127.0.0.1 4040`.

**Core server**

```sh
cargo run --example echo_server        # printf 'hello\r\n' | nc 127.0.0.1 4040
cargo run --example command_server
cargo run --example discovery_server --features command-discovery
cargo run --example session_server     # custom sessions, commands and middleware together
cargo run --example custom_protocol
cargo run --example live_chat
cargo run --example switch_protocol    # first line chooses TEXT or BINARY
cargo run --example stdio_server       # commands over standard input and output
```

**Security and configuration**

```sh
cargo run --example tls_echo_server --features tls            # auto-generates a self-signed cert, or pass `-- cert.pem key.pem`
cargo run --example config_server --features config
cargo run --example bootstrap --features config               # optional path, e.g. `-- servers.toml`
```

**Transports**

```sh
cargo run --example udp_echo_server --features udp            # printf 'hello\r\n' | nc -u 127.0.0.1 4040
cargo run --example kcp_echo_server --features kcp            # pass `-- supersocket` for SuperSocket.Kcp handshake
cargo run --example kcp_echo_client --features kcp,client     # with kcp_echo_server running (also accepts `-- supersocket`)
cargo run --example quic_echo_server --features quic          # auto-generates a self-signed cert, or pass `-- cert.pem key.pem`
cargo run --example quic_echo_client --features quic,client   # with quic_echo_server running; optional `-- cert.pem`
```

**Protocols**

```sh
cargo run --example websocket_echo_server --features websocket        # add `,deflate` for permessage-deflate
cargo run --example websocket_chat --features websocket
cargo run --example websocket_client --features websocket,client      # with websocket_echo_server running; add `,deflate` or pass a URL argument
cargo run --example http_server --features http                       # curl -N http://127.0.0.1:8080/events
```

**Clients**

```sh
cargo run --example echo_client --features client                     # with echo_server running
cargo run --example proxy_client --features proxy -- 127.0.0.1:1080 example.com:80
```

`bench_echo` and `bench_pipeline` are benchmark servers documented in
[`tools/bench`](tools/bench/README.md).

## Architecture and Workspace

### Connection Lifecycle

Each accepted or injected connection flows through the server pipeline in a fixed order:

```text
Listener / accept (max_connections permit)
  -> TCP options & configure_socket
  -> PROXY protocol v1/v2
  -> on_accept
  -> TLS handshake
  -> StreamLayer (global -> per-listener)
  -> ConnectionFactory (per-listener overrides global)
  -> SessionState -> FilterFactory -> PipelineFilter::set_context
  -> Middleware::register_session
  -> [optional require_handshake until complete_handshake()]
  -> SessionContainer + on_connected
  -> PackageReader + PipelineFilter
       -> [PackageHandlingScheduler]
       -> PackageHandler / Commands
       -> SendQueue (single-task inline batched writer)
  -> closing hook -> drain -> SessionContainer remove
  -> Middleware::unregister_session -> on_closed
```

Once a connection obtains its admission permit, `handshake_timeout` bounds every setup step
through `Middleware::register_session` and any required protocol handshake. All user callbacks
(handlers, commands, filters, middleware, state hooks, and factories) run under panic
containment (`catch_panic` / `catch_panic_sync`), and idle sessions release their read and write
buffers back to thread-local pools.

### Workspace Crates

| Crate / Directory | Role |
|---|---|
| `supersocket` | Facade crate: re-exports, `prelude`, feature forwarding, examples, and integration tests |
| `supersocket-proto` | `PipelineFilter` trait, built-in filters including `PackagePartsFilter`, `TextPackage` / `CommandPackage`, `PackageEncoder`, `ProtocolError` (**no `tokio` dependency by default**; optional `codec` feature pulls in `tokio-util`) |
| `supersocket-connection` | Shared server/client I/O core: `PackageReader`, `SendQueue` / `QueueWriter`, `Rewind`, `send_fmt!`, `catch_panic`, gzip |
| `supersocket-server` | `Server` / `ServerBuilder`, `Session`, `Commands`, `Middleware`, `StreamLayer`, PROXY protocol, TLS, `ServerOptions`, `Bootstrap` / `ServerHost` |
| `supersocket-client` | `EasyClient`, `UdpClient`, `Connector` / `ConnectorChain`, proxy connectors, `TypedClientSender` |
| `supersocket-macros` | `#[command]` and `#[command_filter]` procedural macros for command discovery (`command-discovery` feature) |
| `supersocket-websocket` | RFC 6455 `WebSocketServer`, `WebSocketClient`, `permessage-deflate`, custom extensions, standalone `WebSocketCodec` / `WebSocketStream` |
| `supersocket-udp` | `UdpListener`, `UdpListenerFactory`, `SessionKey`, `RouteResolver` |
| `supersocket-kcp` | Reliable ordered KCP streams over UDP (`KcpListener`, `KcpConfig`, `KcpHandshake`, `KcpConnector`) |
| `supersocket-quic` | Multiplexed TLS 1.3 QUIC streams over UDP via `quinn`, `rustls`, and `ring` (`QuicListener`, `QuicConnector`, `QuicConnection`, `QuicInfoExt`) |
| `supersocket-http` | Lightweight HTTP/1.1 (`HttpFilter`, `HttpRequest`, `HttpResponse`, `HttpStreamWriter`, `SseWriter`) |
| [`tools/bench`](tools/bench) | Unpublished load generator (`supersocket-bench`) and benchmark harness |
| [`fuzz/`](fuzz) | Standalone `cargo-fuzz` workspace with 5 fuzz targets (`proto_filters`, `proxy_protocol`, `websocket_handshake`, `websocket_server`, `websocket_client`) |

## Core Server Guide

### Pipeline Filters

| Filter | Framing | Package |
|---|---|---|
| `LineFilter` | Lines ending with `\r\n` | `TextPackage` |
| `CommandLineFilter` | `KEY arg1 arg2\r\n` | `CommandPackage` |
| `TerminatorFilter` | Any byte terminator | Your type |
| `FixedSizeFilter` | Fixed byte size | Your type |
| `FixedHeaderFilter` | Fixed header carrying the body length | Your type |
| `BeginEndMarkFilter` | Begin and end byte marks | Your type |
| `TransparentFilter` | None (yields available bytes) | `Bytes` |
| `PackagePartsFilter` | Staged / multi-part decoding | Your type |
| `CodecFilter` (`codec` feature) | Any `tokio_util::codec::Decoder` | `Decoder::Item` |

For a binary protocol with a fixed header, implement `FixedHeaderProtocol`:

```rust
use supersocket::{FixedHeaderFilter, FixedHeaderProtocol, bytes::Bytes, prelude::*};

#[derive(Default)]
struct MessageProtocol;

impl FixedHeaderProtocol for MessageProtocol {
    type Package = Message;
    const HEADER_SIZE: usize = 5; // opcode, 2-byte body length, 2-byte sequence

    fn body_length(&self, header: &[u8]) -> Result<usize, ProtocolError> {
        Ok(u16::from_be_bytes([header[1], header[2]]) as usize)
    }

    fn decode(&mut self, package: Bytes) -> Result<Message, ProtocolError> {
        // the header followed by the body
    }
}

Server::builder(FixedHeaderFilter::<MessageProtocol>::default)
```

For multi-stage protocols, implement `PackagePartsProtocol` and run it with
`PackagePartsFilter::new(protocol)` (or build dynamically from boxed `PackagePartReader`s with
`PackagePartsFilter::from_parts`). Stages share a partial package and a `PartContext` across
calls, returning `PartStep::NeedMore` to wait for more bytes, `PartStep::Next` to advance stages,
and `PartStep::Complete` to yield a package. `PackagePartsOptions` configures
`max_package_length` across all stages and `max_transitions` (default `32`) to bound successive
stage changes that consume no bytes. A complete package must consume at least one byte.

Anything else implements `PipelineFilter` directly. Returning a replacement filter from
`next_filter` (or using `PipelineFilterExt::then_switch_to`) switches the connection to it
mid-stream, which is how protocol upgrades work. In the
[`switch_protocol`](crates/supersocket/examples/switch_protocol.rs) example, the first line of a
connection chooses between a text and a binary protocol for the rest of its lifetime.

The decoders of built-in filters may be stateful closures, such as a text encoding. With the
`codec` feature, `CodecFilter` runs any `tokio_util::codec::Decoder`, such as
`LengthDelimitedCodec`, as a pipeline filter; at EOF it calls `decode_eof` until no more
packages are produced. Custom filters can override `PipelineFilter::filter_eof`; the default
discards any incomplete package.

Use `Server::builder_with_context` to select framing per connection. The server creates the
session state first, and the factory receives a `FilterContext` exposing `ctx.session_id()`,
`ctx.connection()`, and `ctx.state::<S>()`. When different connections need distinct concrete
filter types producing the same package `P`, implement `FilterFactory<P>` and pass it to
`Server::builder_with_factory`. Both the initial filter and every replacement returned by
`next_filter` receive the same session state via `PipelineFilter::set_context`.

```rust
use supersocket::TerminatorFilter;

Server::builder_with_context(|ctx| {
    let end = if ctx.connection().local_addr().port() == 4040 { "##" } else { "\r\n" };
    TerminatorFilter::new(end, TextPackage::decode)
})
```

### Sessions

A `Session` is a lightweight, cloneable handle: clone it into other tasks and call `send` from
anywhere. Data from concurrent sends is never interleaved. Per-session state implements
`SessionState`, and its fields are reachable directly on the session through `Deref`:

```rust
#[derive(Default)]
struct Chatter {
    name: Mutex<String>,
}

impl SessionState for Chatter {
    async fn on_connected(session: &Session<Self>) {
        *session.name.lock().unwrap() = format!("guest{}", session.id());
    }
}

Server::builder(CommandLineFilter::default)
    .session::<Chatter>() // register before handlers and commands
```

Session state is created via `Default` with `.session::<S>()`, or constructed from connection
metadata (such as peer address or TLS client certificate) with
`.session_with(|connection| S { .. })`. Builder-level `on_connected` and `on_closed` callbacks
run after the corresponding `SessionState` hooks.

`session.server().sessions()` accesses the connected sessions, for example to broadcast.
Broadcasts should not stall behind the slowest client: `try_send` queues data only while buffer
space is available and returns `WouldBlock` otherwise. `for_each` visits sessions in place
without allocating a snapshot, holding the container lock — use it for fast passes that never
call back into the container. `sessions().find(...)` snapshots first, so its predicate may look
up other sessions safely.

```rust
session.server().sessions().for_each(|other| {
    let _ = other.try_send(&line); // skip clients that stopped reading
});
```

After selecting the state type, call `.session_store(store)` to replace the default in-memory
store with a custom `SessionStore<S>` providing synchronous insert, removal, lookup by ID, and
iteration. Keep blocking I/O out of store methods; the server still manages publication, session
counts, and cleanup.

After authenticating a connected session, call `session.bind_key(device_id)` to register an
application key for lookup via `server.info().sessions().get_by_key(device_id)`. Keys are
case-sensitive; `bind_key` returns `false` if the key is empty or the session is not yet
`Connected`. Each session owns at most one key. Rebinding the same key to another session lets
the latest binding win without closing the previous owner, and closing the previous owner leaves
the new binding intact. The key is released automatically when the session closes or detaches, or
explicitly via `session.unbind_key()`.

For zero-copy or allocation-free outbound encoding, `send_with` and `try_send_with` write
directly into the send buffer (like SuperSocket's `SendAsync` with a `PipeWriter` action),
`send_vectored` / `try_send_vectored` write multiple slices together,
`send_package(&encoder, &package)` encodes through a `PackageEncoder`, and `supersocket::send_fmt!`
(exported at `supersocket::send_fmt`, not in `prelude`) formats directly into the buffer without
an intermediate `String`:

```rust
use supersocket::send_fmt;

session.send_with(|buf| encoder.encode(&reply, buf)).await?;
send_fmt!(session, "OK {} items\r\n", items.len()).await?;
```

`session.extensions()` stores arbitrary typed values (`insert`, `get`, `with`, `remove`,
`contains`), which is handy for middleware. Shared application services registered with
`.service(value)` are accessible through `session.server().service::<T>()`. Inspect or control a
session's lifecycle with `session.status()` (`SessionStatus`: `Connecting`, `Connected`,
`Closing`, or `Closed`), `session.closed()` (useful for stopping background tasks spawned for a
session), `session.close(CloseReason)`, and `session.stop_dispatching()` (requires a completed
handshake; stops dispatching subsequent inbound packages while keeping the write path open until
EOF).

### Commands and Filters

```rust
struct Add;

impl AsyncCommand<CommandPackage> for Add {
    fn key(&self) -> String {
        "ADD".into()
    }

    async fn execute(&self, session: &Session, package: CommandPackage) -> HandlerResult {
        let mut sum = 0i64;
        for arg in package.args() {
            sum += arg.parse::<i64>()?;
        }
        session.send(format!("{sum}\r\n")).await?;
        Ok(())
    }
}

Server::builder(CommandLineFilter::default).commands(|commands| {
    commands
        .add(Add)
        .add(Secret.with_filter(RequireLogin)) // a filter for one command
        .filter(Timing);                        // a filter for every command
    commands.on_unknown(async |session, package| {
        session.send(format!("unknown command {}\r\n", package.key)).await?;
        Ok(())
    });
})
```

A `CommandFilter` implements `on_executing` and `on_executed`. Returning `false` from
`on_executing` skips subsequent filters, the command itself, and its matching `on_executed`; when
the command runs, `on_executed` receives its `HandlerResult`.

To associate per-invocation state with a command call, use `commands.filter_with(project, after)`
(or `command.with_projected_filter(project, after)` for one command): `project` borrows the
package before execution and returns `Some(state)` to proceed or `None` to skip, and `after`
receives that state alongside the command result. For asynchronous hooks or metadata inspection,
implement `CommandContextFilter` and install it with `filter_with_context` or
`with_context_filter`. It receives a `CommandContext` exposing `session()`, `key()`,
`command_name()`, and `command::<C>()`, and its `on_executed` still runs if the command panics.

Packages of any type can be dispatched once a mapper turns them into keyed packages via
`commands_with` (like SuperSocket's `UseCommand` with an `IPackageMapper`). With the `json`
feature, `supersocket::{Json, JsonCommand}` decodes a command's body from JSON before running
`execute` (like `JsonAsyncCommand<T>`); an empty or whitespace-only body decodes as JSON `null`
(which `Option<T>` accepts):

```rust
use supersocket::{Json, JsonCommand, bytes::Bytes};

#[derive(Deserialize)]
struct Credentials {
    user: String,
}

struct Login;

impl JsonCommand for Login {
    type Value = Credentials;

    fn key(&self) -> String {
        "LOGIN".into()
    }

    async fn execute(&self, session: &Session, credentials: Credentials) -> HandlerResult {
        session.send(format!("hello {}\r\n", credentials.user)).await?;
        Ok(())
    }
}

// Lines such as `LOGIN {"user": "alice"}`: the first word is the key, the rest is the body.
Server::builder(LineFilter::default).commands_with(
    |line| CommandPackage::decode(Bytes::from(line.text)).map(Some),
    |commands| {
        commands.add(Json(Login));
    },
)
```

#### Command Discovery

Enable `command-discovery` and annotate the `Add` and `Secret` structs above while keeping their
`AsyncCommand` implementations. The server can then register commands by group at startup:

```rust
use supersocket::prelude::*;

#[command]
struct Add;

#[command(group = "admin")]
#[command_filter(RequireLogin)]
#[command_filter(Audit)]
struct Secret;

Server::builder(CommandLineFilter::default).commands(|commands| {
    commands.discover().discover_group("admin").filter(Timing);
})
```

Each `#[command_filter(expr)]` adds one `CommandFilter` to this command. Below `#[command]`,
these attributes need no separate import. In this example,
`RequireLogin` runs before `Audit`. If login fails, both `Audit` and `Secret` are skipped.
On success, the callbacks run in reverse order after `Secret` finishes. If you also specify
`#[command(filter = expr)]`, that filter wraps the entire stack.

`discover()` loads only ungrouped commands, while `discover_group("admin")` loads only commands
in that group. Groups select which commands are registered and do not enforce authorization.
Combine discovery with `add(...)` in the same closure for commands that need injected
dependencies. Duplicate command keys panic during configuration. Discovery only sees modules
compiled and linked into the binary, so declare local modules with `mod` as usual, and reference
external command crates with `use my_commands as _;`. See the runnable
[`discovery_server.rs`](crates/supersocket/examples/discovery_server.rs) example.

Macro options and rules:

- Defaults are `package = CommandPackage` and `state = ()`. Override with
  `#[command(package = MyPacket, state = MyState)]`; both types must match the server's
  `Commands<P, S>`.
- Unit structs are instantiated directly; structs with fields must implement `Default`.
- Override the key with `key = "SUM"` (string literal or expression).
- With the matching features enabled, add `json` for `JsonCommand`, `websocket` for
  `WebSocketCommand`, or both (`#[command(websocket, json)]`) for `JsonWebSocketCommand`.
- Use `crate_path = my_reexport` if `supersocket` is re-exported under another path.
- `#[command]` supports concrete structs only (no generic parameters) and preserves `#[cfg(...)]`
  attributes on the struct.

### Middleware

A `Middleware<S>` hooks into both server and session lifecycles:

- `order()` (default `0`) controls execution order: lower values run first in `start` and
  `register_session`; `unregister_session` and startup-failure rollbacks run in reverse order;
  `shutdown` runs after all sessions have stopped.
- `start(&ServerInfo)` runs after listeners bind (rolling back already-started middleware in
  reverse on error or panic), and `shutdown(&ServerInfo)` releases server-wide resources.
- `register_session(&Session<S>)` runs within `handshake_timeout`; returning `false`, panicking,
  timing out, or cancelling rolls back every previously registered middleware in reverse order
  and closes the connection without running connected or closed hooks.
- `unregister_session(&Session<S>)` runs when an admitted session closes.

```rust
struct ConnectionLimit {
    limit: usize,
    current: AtomicUsize,
}

impl<S: SessionState> Middleware<S> for ConnectionLimit {
    async fn register_session(&self, _session: &Session<S>) -> bool {
        if self.current.fetch_add(1, Ordering::SeqCst) < self.limit {
            true
        } else {
            self.current.fetch_sub(1, Ordering::SeqCst);
            false
        }
    }

    async fn unregister_session(&self, _session: &Session<S>) {
        self.current.fetch_sub(1, Ordering::SeqCst);
    }
}
```

Sessions connect concurrently, so an admission limit tracks its own atomic counter rather than
reading `session_count()`, which counts only sessions already registered after concurrent
middleware checks complete.

### Walkthrough: Sessions, Commands and Middleware

[`session_server.rs`](crates/supersocket/examples/session_server.rs) combines these extension
points in a runnable server using composition and traits. No optional features are required:

| Component | Responsibility |
|---|---|
| `UserState` / `Session<UserState>` | Keeps a separate display name for each connection; `SessionState` sends the greeting and logs closure |
| `ConnectionLimit` | Session middleware that admits at most two connections, rejects the rest, and releases slots when admitted connections close |
| `Name`, `WhoAmI`, `Echo`, `Quit` | Implement `AsyncCommand` to set a name, inspect state, echo a message, and close the session |
| `RequireName` | A filter on `ECHO` only, requiring a display name; a rejected command leaves the connection usable |
| `Audit` | A global command filter logging dispatch before and after recognized commands, including those skipped by a command's own filter |

Start the server:

```sh
cargo run --example session_server
```

Send commands from another terminal; `printf` supplies the CRLF required by the protocol:

```sh
printf 'ECHO hello\r\nNAME alice\r\nWHOAMI\r\nECHO hello\r\nQUIT\r\n' | nc 127.0.0.1 4040
```

Expected replies:

```text
READY commands: NAME <name>, WHOAMI, ECHO <text>, QUIT
ERR set NAME first
OK name=alice
OK name=alice
OK echo=hello
BYE
```

Command names are uppercase. Display names allow 1–32 ASCII letters, digits or underscores.
`NAME` only sets a display name for this connection; it does not authenticate a user.
Before a name is set, `WHOAMI` replies `OK name=anonymous`; unknown commands reply
`ERR unknown command`. `QUIT` sends its goodbye before closing the connection.

Run `nc 127.0.0.1 4040` in three terminals and keep the connections open: the third receives
`ERR server busy` and disconnects. Closing either admitted connection makes room for another.
Server logs show middleware admission, session connection, command filtering, slot release and
session closure. Ctrl+C shuts the server down gracefully. To use a different port, run
`cargo run --example session_server -- 127.0.0.1:4041` and connect clients to that port.

### Package Handling, Errors, Timeouts and Scheduling

```rust
use supersocket::{PackageHandling, prelude::*};

Server::builder(LineFilter::default)
    .on_package(handler)
    .on_error(async |session, error| match error {
        PackageError::Timeout(_) => ErrorAction::Continue,
        _ => ErrorAction::Close,
    })
    .configure(|options| {
        options.package_handling_timeout = Duration::from_secs(10);
        options.package_handling = PackageHandling::Concurrent { max_in_flight: 16 };
        options.idle_session_timeout = Some(Duration::from_secs(300));
        options.send_timeout = Some(Duration::from_secs(30));
    })
```

By default (`PackageHandling::Serial`), a session's packages are handled one at a time in order.
In `PackageHandling::Concurrent { max_in_flight }`, up to `max_in_flight` packages for a session
run concurrently on the runtime's worker threads. Without an `on_error` hook, handler errors are
logged and the session stays open. A pending `on_error` callback gets its own
`package_handling_timeout`. Once the session starts closing, `on_error` may be skipped or
cancelled while waiting for a reply to enter the send queue — use a `Drop` guard for cleanup
that must always run.

Use `on_error_with_context(extract, handler)` in place of `on_error` when error handling needs
per-invocation metadata such as a request ID. `extract` borrows the package before scheduling so
you copy only the fields you need, and its output belongs strictly to that invocation even when
concurrent commands finish out of order. If `extract` panics, the session closes with
`CloseReason::InternalError`.

```rust
Server::builder(CommandLineFilter::default)
    .on_package(handler)
    .on_error_with_context(
        |p| p.body.split_whitespace().next().map(str::to_owned),
        async |session, error, request_id| {
            tracing::warn!(session = session.id(), ?request_id, %error);
            ErrorAction::Continue
        },
    )
```

Two additional core building blocks support custom stateful protocols (such as WebSocket):

- Implement `PackageHandler` directly for typed handlers whose `closing` hook can queue a
  goodbye frame before draining.
- Call `ServerBuilder::require_handshake()` to keep a new session out of `SessionContainer` and
  defer `on_connected` until your handler calls `session.complete_handshake()`. Handshake
  packages run serially, bypass the scheduler, and share `handshake_timeout`.

Install a shared `PackageHandlingScheduler` with `.package_handling_scheduler(policy)` to
coordinate work across sessions (for example, to cap active handlers server-wide). Inspect
`task.session()` and `task.package()`, then call `task.run().await` to execute the handler once.
Handshake packages bypass the scheduler; queueing and execution share
`package_handling_timeout`; closing a session cancels queued work; and in concurrent mode
packages may reach the scheduler out of order.

`idle_session_timeout` closes sessions that neither received nor sent anything for that long, so
push-only streams (such as Server-Sent Events) remain open while active.
`session.last_received_time()` and `session.last_sent_time()` distinguish inbound from outbound
activity. Empty sends or encoders that append zero bytes do not reset the idle timer.

Default `ServerOptions` values:

| Option | Default | Notes |
|---|---|---|
| `name` | `"supersocket"` | Server instance name (required and non-blank in `Bootstrap` files) |
| `listeners` | `[]` | Built-in TCP/Unix listeners (each requires `address` or `path`, not both) |
| `max_package_length` | `1 MiB` (`1_048_576`) | Must be `> 0` |
| `receive_buffer_size` | `4 KiB` (`4_096`) | Must be `> 0` on server (`build()` rejects `0`); idle sessions hold no buffer |
| `package_handling_timeout` | `30s` | Must be `> 0`; also bounds pending `on_error` callbacks |
| `package_handling` | `PackageHandling::Serial` | `Concurrent { max_in_flight }` requires `max_in_flight > 0` |
| `idle_session_timeout` | `None` (disabled) | When `Some`, must be `> 0` and requires `clear_idle_session_interval > 0` |
| `clear_idle_session_interval` | `120s` (2m) | Must be `> 0` when `idle_session_timeout` is `Some` |
| `send_timeout` | `None` (disabled) | When `Some`, must be `> 0` |
| `send_buffer_limit` | `64 KiB` (`65_536`) | `0` is allowed (accepts one send at a time when queue is empty) |
| `close_timeout` | `5s` | `0s` is allowed; bounds graceful drain on close/detach |
| `handshake_timeout` | `10s` | Must be `> 0`; covers admission through `register_session` and protocol handshake |
| `max_connections` | `None` (unlimited) | When `Some`, must be `> 0` (`Some(0)` is invalid) |

### Server Lifecycle, Limits and Shutdown

```rust
Server::builder(LineFilter::default)
    .on_accept(|connection| !banned(connection.remote_addr().ip())) // before TLS, costs nothing
    .configure(|options| {
        options.max_connections = Some(10_000); // limits connections being served
        options.handshake_timeout = Duration::from_secs(10); // from admission to connected
    })
```

`on_accept` runs after PROXY protocol decoding (so `remote_addr()` is already the client's IP)
and before TLS or stream layers. It applies uniformly to TCP, Unix, custom listeners, and
`serve_connection`.

At `max_connections`, each listener holds at most one accepted socket waiting for a slot while
further peers wait in the listen backlog; waiting for a slot does not count toward
`handshake_timeout`. Once admitted, `handshake_timeout` bounds the PROXY protocol header, TLS
handshake, stream layers, `ConnectionFactory`, `Middleware::register_session`, and any required
protocol handshake.

`server.status()` and `session.server().status()` report the server's `ServerStatus` (`Idle`,
`Starting`, `Running`, `Draining`, `Stopping`, `Stopped`). While listeners bind and middleware
starts, `server.status()` returns `ServerStatus::Starting`. `serve_connection()` accepts
connections only after startup succeeds and continues accepting while draining. If shutdown
interrupts startup, `shutdown()` waits for rollback to finish. Closing a session cancels pending
`on_connected` callbacks, so guard resources held across `.await` with `Drop`.

For rolling restarts, `stop_accepting()` closes listeners while active sessions finish. `run()`
waits for `shutdown_signal()` (Ctrl+C or SIGTERM), and `run_until(signal)` stops on any custom
future. `Server` implements `Clone`, so other tasks can inspect its status or trigger shutdown.

`session.close_reason()` returns the first recorded `CloseReason`. Note that during shutdown,
`session.closed().await` can wake before the reason is recorded, so `close_reason()` may still
return `None` immediately upon wakeup.

`on_started` callbacks run in registration order once listeners have started: `start()` and
`run()` schedule them in the background, whereas `start_async().await` waits for them to finish;
shutdown cancels pending startup callbacks. After sessions and middleware stop, `on_shutdown`
callbacks run in reverse registration order, which is useful for awaiting background tasks. Every
caller awaiting `shutdown().await` waits for them to complete — bound long cleanup operations and
never await shutdown of the same server from inside a callback.

## Transports, Security and Stream Layers

### TLS

Enable the `tls` feature and configure a PEM certificate chain and private key on any TCP or Unix
listener:

```rust
use supersocket::{ListenOptions, TlsOptions};

.configure(|options| {
    options.listeners.push(ListenOptions {
        tls: Some(TlsOptions::new("cert.pem", "key.pem")),
        ..ListenOptions::new("0.0.0.0:4443")
    });
})
```

The TLS handshake runs in the connection's own task so slow peers never block accepting, and it
shares `handshake_timeout` with the rest of connection setup.

For mutual TLS, specify the client CA bundle and inspect `TlsInfo` in your handlers:

```rust
let tls = TlsOptions {
    client_ca: Some("clients.pem".into()),
    client_auth_optional: false, // true also accepts clients without a certificate
    ..TlsOptions::new("cert.pem", "key.pem")
};
// In a handler: session.tls_info().unwrap().peer_certificates()
```

`TlsInfo` also exposes `alpn_protocol()`, `server_name()`, and `protocol_version()`. For custom
ALPN, SNI certificate resolvers, or advanced rustls settings, supply a complete
`rustls::ServerConfig` with `TlsOptions::with_config(Arc::new(server_config))` (this replaces
`cert`, `key`, `client_ca`, and `client_auth_optional`, and combining them is rejected at
validation time).

### PROXY Protocol and TCP Socket Tuning

Behind HAProxy, nginx, or an AWS Network Load Balancer sending PROXY protocol headers (v1 or v2),
enable `proxy_protocol: true` on the listener. `session.remote_addr()` then reports the client's
address before `on_accept` and middleware run, and `session.proxy_info()` exposes `version()`,
`command()`, `source()`, `destination()`, `proxy_addr()`, and `tlvs()`. Connections missing or
sending an invalid header are closed, so enable it only on proxy-fronted listeners.

```rust
ListenOptions {
    proxy_protocol: true,                         // v1 and v2; decoded before TLS if both are on
    keepalive: Some(Duration::from_secs(60)),     // TCP keepalive
    socket_receive_buffer_size: Some(256 * 1024), // SO_RCVBUF; also socket_send_buffer_size
    backlog: 1024,                                // listen queue length (default: 1024)
    no_delay: true,                               // TCP_NODELAY (default: true)
    ..ListenOptions::new("0.0.0.0:4040")
}
```

Setting `reuse_port: true` enables `SO_REUSEPORT` before binding, allowing multiple servers (such
as one per current-thread runtime) to bind the same TCP address while the kernel distributes new
connections across them. It applies on Unix platforms except Solaris, illumos, Cygwin, and NuttX,
and is ignored elsewhere and on Unix-socket listeners. Be careful operationally: because every
socket setting `SO_REUSEPORT` can bind the port, starting a stray second process will bind
without `AddrInUse` and start receiving traffic. Use
`ServerBuilder::configure_socket(|stream| ...)` to apply any other TCP socket options to accepted
connections.

### Unix Sockets, Custom Listeners and Stream Layers

#### Unix Domain Sockets and Custom Listeners

Listeners are not limited to TCP. Add Unix domain sockets or any custom transport implementing
`Listener` (like SuperSocket's `IConnectionListener`): its connections are served like built-in
listeners within `max_connections` and `handshake_timeout`, and `stop_accepting()` stops it:

```rust
Server::builder(LineFilter::default)
    .listen("0.0.0.0:4040")
    .listen_unix("/tmp/app.sock") // or `path = "/tmp/app.sock"` in a config file
    .listener(my_listener)        // anything implementing `Listener`
```

A stale Unix socket file left by an earlier crash is replaced on bind, whereas a socket still
served by a live process fails `start()` with `AddrInUse`; the file is removed when the listener
closes. `start()` returns `Vec<ListenAddr>` (`Tcp`, `Unix`, `Other`).

Use `.listener_factory(factory)` to defer binding until `start()`. A `ListenerFactory` (or a
closure returning `io::Result<L>`) creates a fresh listener on each startup attempt; failed
startups release factory-created listeners while keeping pre-bound `.listener(...)` instances
for retry. Reported addresses list built-in TCP and Unix endpoints first, followed by custom
listeners in registration order. Use `.listener_factory_with(bind, configure)` when `bind` needs
the final `&ServerOptions` or when you want to attach per-listener `ListenerSetup`.

#### External Connections and Protocol Handover

Hand external streams directly to a running server with
`server.serve_connection(stream, ConnectionInfo::default())?` — for example standard input and
output joined with `tokio::io::join` (see
[`stdio_server`](crates/supersocket/examples/stdio_server.rs)) or a connection upgraded by an
external HTTP server. Injected connections participate in middleware, the session container, and
graceful shutdown, and a server can run with no listeners at all. When `require_handshake()` is
enabled and the handshake was already parsed upstream, use `serve_connection_with_handshake`.

A session can hand its underlying connection back with `session.detach()` (like SuperSocket's
`DetachAsync`). Once `detach()` succeeds, new sends and sends waiting for queue space fail with
`BrokenPipe`, the writer drains already-accepted bytes within `close_timeout`,
`PackageHandler::closing` is skipped, and the session closes with `CloseReason::Detached`.
Handover occurs after the handler returns, so await the returned `Detaching` future from another
task (awaiting it inside the handler would deadlock); it yields `Option<Detached>` containing
`reader`, `writer`, and `buffered` read-ahead bytes (or call `.into_stream()`). Only unconsumed
bytes are handed over. To switch protocols cleanly at a package boundary, use serial handling or
`max_in_flight = 1`; higher concurrency may dispatch later packages before detach runs.

```rust
let detaching = session.detach()?;
tokio::spawn(async move {
    if let Some(connection) = detaching.await {
        let _ = websocket_server
            .serve_connection(connection.into_stream(), ConnectionInfo::default());
    }
});
```

`session.detach()` builds on the low-level detach primitives in `supersocket::connection`
(`supersocket-connection`), which you can also use directly when writing a custom connection loop
or protocol-switching client:

- `SendQueue::seal()` rejects new sends and wakes senders waiting for buffer space while letting
  an already-admitted encoder finish and keeping the writer running until `close()` or `detach()`.
- `SendQueue::detach()` stops accepting new sends like `close()`, wakes the writer and waiting
  senders, drains queued batches, and leaves the underlying `AsyncWrite` transport open (skipping
  `poll_shutdown`).
- Drive draining with `SendQueue::writer(write_half, send_timeout)` (`QueueWriter::poll_drain` or
  `QueueWriter::finish().await`), then call `QueueWriter::into_inner()` to recover `Option<W>`
  (`None` if a write, flush, timeout, or shutdown error already dropped it). Use `writer(...)`
  rather than `run_writer(...)` when you need the transport back.
- `PackageReader::into_parts()` returns `(reader, buffered)` containing the underlying `AsyncRead`
  and any bytes already read from the socket but not yet consumed by the filter.
- `Rewind::new(buffered.freeze(), stream)` places those unconsumed bytes back in front of the
  stream (releasing the prefix buffer as soon as it is empty or consumed) while forwarding writes
  directly to the underlying stream.

```rust
use supersocket::{
    connection::{PackageReader, ReadOptions, Rewind, SendQueue},
    prelude::*,
};

let (read_half, write_half) = tokio::io::split(stream);
let reader = PackageReader::new(
    read_half,
    Box::new(LineFilter::default()),
    ReadOptions::default(),
);
let queue = SendQueue::new(64 * 1024);
let mut writer = queue.writer(write_half, None);

// Drain queued replies without shutting down the transport, then recover both halves.
queue.detach();
writer.finish().await?;
let (read_half, buffered) = reader.into_parts();
let Some(write_half) = writer.into_inner() else {
    return Ok(());
};
let stream = Rewind::new(buffered.freeze(), read_half.unsplit(write_half));
```

#### Stream Layers and Per-Listener Setup

A `StreamLayer` wraps every connection after the TLS handshake (like SuperSocket's
`IConnectionStreamInitializer`). With the `gzip` feature, `GzipLayer` compresses streams
bidirectionally on the server and `GzipConnector` matches it on the client:

```rust
Server::builder(LineFilter::default).stream_layer(GzipLayer)
EasyClient::builder(LineFilter::default).connector(GzipConnector)
```

Use `.listen_with` for a single listener or `.configure_listeners` to customize TCP and Unix
listeners already present in `ServerOptions`:

```rust
Server::builder(LineFilter::default)
    .listen_with("127.0.0.1:4040", |setup| setup.stream_layer(GzipLayer))
    .listen("127.0.0.1:4041")
```

Setup order is fixed: TLS runs first, then global `StreamLayer`s, then per-listener layers, and
finally `ConnectionFactory` (which can produce independent read and write halves). A per-listener
`ConnectionFactory` overrides the global factory, while the global factory also applies to custom
listeners and `serve_connection`. All of these steps share `handshake_timeout`. Note that calling
`.options(...)` replaces the options struct and clears any earlier `.listen_with(...)` entries.

### UDP

Enable the `udp` feature to serve datagrams as sessions through `UdpListener` (like
SuperSocket's `UseUdp()`): the first datagram from a peer opens a session, subsequent datagrams
route to it according to a `SessionKey` (like SuperSocket's `IUdpSessionIdentifierProvider`), and
outbound writes return as datagrams. Because UDP peers never close explicitly, set
`idle_session_timeout` to reclaim silent sessions:

```rust
Server::builder(LineFilter::default)
    .on_package(echo)
    .configure(|options| options.idle_session_timeout = Some(Duration::from_secs(60)))
    .listen_udp("0.0.0.0:4040")
```

- **Datagram sizing and outbound boundaries**: All `UdpListener` instances ignore empty (0-byte)
  datagrams. Incoming datagrams are truncated to `max_datagram_size` (default 64 KiB) before
  computing the session key; on Windows, the listener allocates at least a 64 KiB receive buffer
  so the sender address is preserved. By default, writes are batched and replies exceeding
  `max_send_size` (default 8 KiB) are split across multiple datagrams; per-session inbound queues
  default to `queue_capacity` of `64` (incoming datagrams that exceed the queue are dropped). Set
  `.preserve_datagram_boundaries(true)` when each non-empty send (including all slices of a
  single `send_vectored`) must become exactly one UDP datagram; sends larger than `max_send_size`
  then fail without affecting earlier packets, while inbound framing still depends on the
  pipeline filter.
- **Custom routing and async resolution**: `listen_udp` uses default address keying (`ByAddress`)
  and default limits. For custom settings, build a `UdpListener` via `.listener_factory(...)` or
  pass a pre-bound `UdpListener` to `.listener(...)`:
  1. `.keyed_by(...)` computes a synchronous candidate key from `(remote, datagram)`, letting a
     moving peer keep its session while replies track its latest source address.
  2. `.expose_key()` (after `.keyed_by(...)`) exposes the routing key through
     `ConnectionInfo::transport_key::<T>()` in factories; treat peer-supplied keys as untrusted
     and authenticate them before binding application identities.
  3. `.route_resolver(...)` (after `.keyed_by(...)`) awaits an async lookup returning
     `Option<Key>` (`None` drops the datagram). Receive order per source address is preserved in
     a bounded queue (overflow drops excess datagrams). Defaults are
     `route_resolve_concurrency(64)` and `route_resolve_timeout(5s)`; setting concurrency to `1`
     enforces global receive order at the cost of head-of-line delay across peers.
- **Receive task and error recovery**: A dedicated receive task keeps active sessions running
  even when the server is waiting for a `max_connections` slot (a new peer's first datagram is
  dropped like network packet loss). On transient receive errors (interrupts, connection reset or
  refused, etc.), existing sessions stay alive: the listener retries immediately once, then backs
  off up to 100 ms, resetting on the next successful receive. Active sessions continue receiving
  after `stop_accepting()`.

### KCP

Enable `kcp` for the server and add `client` for `KcpConnector`. `KcpServerBuilderExt` is in the
`prelude` (alongside `UdpServerBuilderExt` when `udp` is enabled) and registers a
`KcpListenerFactory`. Because KCP binds UDP, it can share a port number with TCP, though it needs
a separate UDP port from any raw `UdpListener`.

```rust
use supersocket::{kcp::{KcpConfig, KcpConnector}, prelude::*};

let config = KcpConfig::default().mtu(1200);
let server = Server::builder(LineFilter::default)
    .listen_kcp("127.0.0.1:4040", config.clone())
    .on_package(async |session, package| {
        session.send(format!("{}\r\n", package.text)).await?;
        Ok(())
    })
    .build()?;
server.start()?;

let mut client = EasyClient::builder(LineFilter::default)
    .transport(KcpConnector::new(config))
    .connect("127.0.0.1:4040")
    .await?;
client.send("hello\r\n").await?;
let reply = client.receive().await?;
client.close().await;
server.shutdown().await;
```

- **Handshake modes**: `KcpHandshake::Standard` (default) lets the client pick a fresh nonzero
  conversation ID (or set one via `KcpConnector::conv`); `connect()` opens a local UDP socket,
  the client must send first to create a server session, and you should use a response deadline
  when you need to confirm reachability. For .NET SuperSocket.Kcp interoperability, set
  `.handshake(KcpHandshake::SuperSocket)` on both ends (or pass `-- supersocket` to both
  examples): the client retries a 24-byte Hello (`cmd = 0x80`, `conv = 0`) every 250 ms until the
  server assigns an ID, then repeats a KCP window size and window probe with that ID every 250 ms
  until the server's KCP engine answers, which takes one round trip more than the Hello. So
  `connect()` returns once the server has accepted the session, and fails with `TimedOut` if both
  steps together exceed `handshake_timeout`. A server at `max_connections` can hold one accepted
  session until a slot frees, so its `on_connected` may run later.
- **Source addresses**: In SuperSocket mode, Hellos wait in a queue bounded by
  `max_pending_connections`, and the server answers them only while it accepts. It derives each
  ID from the client's address and a per-listener key, like a TCP SYN cookie, and follows the
  reply with a KCP window probe that it repeats after a quarter, a half and three quarters of
  `handshake_timeout` while it accepts, so each Hello gets at most five 24-byte datagrams. At
  most `max_pending_connections` replies have their probes repeated at a time, each for up to
  three quarters of `handshake_timeout`, so about 17 Hellos per second (64 in 3.75 s with the
  defaults) that never confirm their IDs, as forged ones do not, leave new replies with only
  their first probe. `KcpConnector` confirms its ID on its own, but a client that relies on the
  probes, such as one whose protocol waits for the server or a .NET client, then loses its
  tolerance of lost datagrams. The server creates the session only when the first data or a
  window size with that ID arrives from the same address within one to two
  `handshake_timeout`s. A window probe opens nothing, so neither a forged source address nor a
  UDP echo service at that address can open a session, short of guessing the 32-bit ID: an
  address has 8 valid IDs at a time, so a blind guess succeeds with a probability of 8 in 2^32
  per datagram. The ID of a closed session is neither accepted nor assigned again for two
  `handshake_timeout`s, so its late packets cannot reopen it. An address gets at most four IDs in
  each period of `handshake_timeout`, including those of recently closed sessions: a client that
  reconnects more often from a fixed local port waits for the next period and may time out. Any KCP
  engine answers the server's probe with its window size, so clients of server-first protocols need
  not send first. Such a client counts itself connected once it has the reply, though, so if its
  engine misses every probe, its session never opens: let it send first or give it an application
  timeout. For the same reason, a KCP endpoint at a forged address that opens a session for any
  first packet can still open one: authenticate clients or set `idle_session_timeout` if that
  matters. Standard mode cannot verify source addresses: one datagram with a forged source opens a
  session, which lasts until three keep-alive intervals pass in silence. Neither mode authenticates
  peers or encrypts traffic.
- **Waiting sessions**: In SuperSocket mode, a client may give up while its session waits in the
  listener for the server to accept it, for example at `max_connections`. The server accepts a
  session at once if it opened while it was accepting, or less than 100 ms before, however late the
  accepting task wakes up. It sends any other session a window probe and accepts it once a datagram
  other than a window probe arrives for it, as long as that datagram arrived while the server was
  accepting or less than 100 ms before: an older one may be from a client that has given up since,
  so the check starts over. A waiting `KcpConnector` repeats its confirmation every 250 ms, and any
  KCP engine answers the probe. The server repeats the probe halfway and drops the session if none
  arrives within half of `handshake_timeout` after the repeat, which is `handshake_timeout` after
  the check started unless it was not accepting when the repeat came due. It keeps answering Hellos
  meanwhile. It checks at most `max_pending_connections` sessions at a time and drops a session that
  waited while all are taken, which retires its ID: the client's `connect` fails with `TimedOut`,
  and a client that reconnects from a fixed local port may have to wait for the next period of
  `handshake_timeout`. This happens in particular after a long pause in accepting, as while a server
  at `max_connections` waits for long sessions to end, because the checks of clients that stayed
  silent through the pause then keep their places for half of `handshake_timeout` after accepting
  resumes. This covers the sessions that wait in the listener only. The server accepts a connection
  before it waits for a connection slot, so the one session that it holds meanwhile is not checked
  again: if its client gives up, it still runs `on_connected` and holds the slot until its
  keep-alive expires.
- **Framing and shutdown**: Use matching application framing on both ends. The send queue batches
  writes while KCP handles segmentation, ordering, and retransmission. A completed `send` does
  not confirm peer delivery, so leave room for outstanding ACKs in `close_timeout`.
- **Defaults and resilience**: `KcpConfig` defaults to `mtu(1400)`, `stream_mode(true)`,
  `window_size(32, 128)`, `handshake_timeout(5s)`, `keep_alive(30s)` (peers silent for three
  keep-alive intervals expire, 90 seconds by default), and `max_pending_connections(64)` (which
  also bounds unanswered Hellos, probes to repeat and waiting sessions under check), with
  `fast_mode()` for low-latency retransmission. `start()` reports
  `ListenAddr::Other("kcp://...")`. A busy route can drop a datagram before KCP acknowledges it (KCP
  retransmits automatically). Transient UDP receive errors back off up to `100 ms` without tearing
  down live streams. Reports of ICMP errors for earlier sends, which Windows returns for probes to
  clients that are gone, do not back off unless 1,024 arrive in a row without a datagram. Active
  streams keep draining after `stop_accepting()`. Datagrams from port 0 or from unspecified,
  multicast or broadcast addresses are dropped, and a handshake reply that cannot be sent to one
  peer does not disturb accepting others.

### QUIC

Enable `quic` for the server and add `client` for `QuicConnector` and `QuicConnection`.
`QuicServerBuilderExt` is in the `prelude`. QUIC embeds `quinn`, `rustls`, and `ring` directly
and does not require the `tls` feature. `.listen_quic(address, config)` registers a
`QuicListenerFactory` and reports `ListenAddr::Other("quic://...")` from `start()`; pass a
pre-bound `QuicListener` (`bind`, `from_socket`, or `from_std_socket`) to `.listener(...)` when
you need `local_addr()` before starting. Because QUIC runs over UDP, it can share a port number
with TCP.

```rust
use supersocket::{
    prelude::*,
    quic::{QuicClientConfig, QuicConnector, QuicServerConfig},
};

let server_config = QuicServerConfig::new("cert.pem", "key.pem").alpn_protocols(["echo"]);
let server = Server::builder(LineFilter::default)
    .listen_quic("0.0.0.0:4433", server_config)
    .on_package(async |session, package| {
        session.send(format!("{}\r\n", package.text)).await?;
        Ok(())
    })
    .build()?;
server.start()?;

let client_config = QuicClientConfig::new().alpn_protocols(["echo"]); // Mozilla roots
let connection = QuicConnector::new(client_config)
    .connect_connection("example.com:4433")
    .await?;

let mut first = EasyClient::builder(LineFilter::default)
    .transport(connection.clone())
    .connect("example.com:4433")
    .await?;
let second = EasyClient::builder(LineFilter::default)
    .transport(connection)
    .connect("example.com:4433")
    .await?;
first.send("hello\r\n").await?;
let reply = first.receive().await?;
first.close().await;
second.close().await;
server.shutdown().await;
```

- **Stream-to-session model**: Each client-initiated bidirectional QUIC stream becomes a
  `Session`. Per RFC 9000, the server observes a new stream only after the client sends its first
  bytes (or `FIN`) on it. Use matching application framing on both ends.
- **Admission and buffering limits**: `QuicServerConfig` bounds admission with
  `max_concurrent_handshakes` (default `256`), `max_concurrent_connections` (default unlimited)
  and `max_pending_streams` (default `128`). Once at least half of the handshakes or half of the
  connections, rounded up, are in use, an Initial packet without an address validation token gets
  a QUIC Retry packet, which quinn clients answer automatically, so Initials with forged source
  addresses hold at most half of each, rounded up. `max_concurrent_connections` counts a
  connection from the start of its handshake until it closes, including connections that never
  open a stream and so create no session for `ServerOptions::max_connections` to count. While at
  least half of the connections are in use, a new connection takes one more round trip for the
  Retry, unless its client presents a token that the server sent it on an earlier connection;
  `QuicConnector` (and its clones) reuses one `quinn::ClientConfig` and therefore keeps such
  tokens across its connections, while separate `QuicConnector` instances share them only with a
  `QuicClientConfig::with_quinn` configuration. While
  the `max_pending_streams` backlog is full, streams of a closed connection wait for room for at
  most `handshake_timeout`, during which the connection still counts toward
  `max_concurrent_connections`; then they are dropped with the data sent on them. On both ends,
  `receive_window` (default `10_000_000` bytes) bounds the bytes a peer may send on one connection
  before they are read, including bytes of streams still waiting to be accepted; quinn's stream
  window adds a limit of 1.25 MB per stream. Neither end accepts QUIC DATAGRAM frames, and a client
  lets the server open no streams.
- **Client and stream multiplexing**: Pass `QuicConnector::new(config)` to `.transport(...)` to
  open a QUIC connection and stream in one step (use `.server_name(...)` when dialing an IP
  address and `.local_addr(...)` to choose the local UDP bind address). Calling
  `connect_connection(target)` returns a cloneable `QuicConnection` (which also implements
  `Connector`, ignoring the target passed to `EasyClient::connect`) so multiple `EasyClient`
  handles can open multiplexed bidirectional streams over one QUIC connection and TLS 1.3
  session without cross-stream head-of-line blocking.
- **TLS 1.3, defaults and metadata**: Every connection is encrypted and authenticated with
  TLS 1.3 (`quinn`, `rustls`, and `ring`). Construct `QuicServerConfig` with `new(cert, key)`,
  `from_der`, `with_rustls`, or `with_quinn`, and enable mutual TLS via `.client_ca(path)` and
  `.client_auth_optional(bool)`. Construct `QuicClientConfig` with `new()` (Mozilla roots),
  `with_root_certificates`, `from_pem_ca`, `from_der_ca`, `with_rustls`, or `with_quinn`.
  Both ends default to `handshake_timeout: 10s`, `max_idle_timeout: Some(30s)`,
  `keep_alive_interval: None`, and `receive_window: 10_000_000`; `max_concurrent_bidi_streams`
  defaults to `100` on the server and `0` on the client. On the server, `handshake_timeout` also
  bounds how long streams of a closed connection wait for backlog room, as described above. With
  `with_quinn`, overriding ALPN, client auth, or transport fields on the wrapper is rejected at
  validation time, and the quinn config keeps its own `TransportConfig`: quinn's defaults accept
  DATAGRAM frames and streams that nobody reads (unidirectional ones, and on a client bidirectional
  ones too) and leave the connection receive window unbounded, so set limits there. The listener
  limits above, Retry included, still apply. Sessions report `session.is_secure() == true`, and
  `QuicInfoExt` (`session.quic_info()` and `connection_info.quic_info()`) exposes `connection_id()`,
  `stream_id()`, `alpn_protocol()`, `server_name()`, and `peer_certificates()`.
- **Shutdown and draining**: Graceful close finishes the QUIC send stream and waits up to
  `close_timeout` for peer acknowledgement; aborted or timed-out streams emit `RESET_STREAM`
  instead of a clean `FIN`. `stop_accepting()` refuses new handshakes and streams while active
  stream sessions keep running.

## Application Protocols

### WebSocket

#### Server Basics and Handshake Validation

Enable the `websocket` feature. `WebSocketServer` runs directly on the core server: an initial
handshake filter parses the HTTP upgrade request and switches to a frame filter, and a session
joins the session container only after its handshake completes, so broadcasts never reach
upgrading connections. Adding TLS to a listener provides `wss://`.

```rust
use supersocket::websocket::{Accept, Rejection, WebSocketServer};

WebSocketServer::builder()
    .subprotocols(["chat.v1"])
    .on_handshake(async |session| match session.request().query() {
        Some("token=secret") => Ok(Accept::new()),
        _ => Err(Rejection::new(401, "log in first")),
    })
    .on_message(async |session, message| {
        for other in session.sessions() {
            let _ = other.try_send(&message); // broadcast; slow clients are skipped
        }
        Ok(())
    })
    .listen("0.0.0.0:4040")
    .build()?
    .run()
    .await
```

#### Keep-Alive, Limits and Closing

Send welcome messages in `on_connected`; attempting to send during `on_handshake` returns
`NotConnected`. `session.close(CloseCode::NORMAL, "bye")` is synchronous: it queues the closing
handshake, wakes tasks awaiting `closed()`, and falls back to closing after `close_timeout`.
Shutting down the server sends `1001` (Going Away) to all connected clients.

`max_package_length` caps both individual frames and reassembled messages. `ping_interval`
periodically pings connected clients and `pong_timeout` closes silent peers; both durations must
be positive, setting only `pong_timeout` sets `ping_interval` to half of it, and `build()` fails
if the resulting interval is zero or exceeds the clock range:

```rust
WebSocketServer::builder()
    .ping_interval(Duration::from_secs(30))
    .pong_timeout(Duration::from_secs(90))
```

#### Commands and Subprotocols

Text messages can be dispatched to commands (like SuperSocket's `UseCommand` for WebSocket),
using the first word as the command key and the remainder as arguments. Implement
`WebSocketCommand`, or `JsonWebSocketCommand` with the `json` feature; use
`commands.add_filtered(command, filter)` to attach a filter to a single command, or
`commands.discover()` / `commands.discover_group(...)` with `command-discovery` and
`#[command(websocket)]` (or `#[command(websocket, json)]`).

Individual subprotocols can also register dedicated message or command handlers (like
`UseWebSocketMessageHandler`); the first matching subprotocol in server registration order wins:

```rust
WebSocketServer::builder()
    .commands(|commands| {
        commands.add(Add);        // `WebSocketCommand<CommandPackage>`: "ADD 1 2" -> "3"
        commands.add(Json(Join)); // feature "json": `JsonWebSocketCommand`, "JOIN {\"room\": \"lobby\"}"
    })
    .subprotocol("chat", |chat| chat.on_message(broadcast))
    .subprotocol("calc", |calc| calc.commands(|commands| { commands.add(Add); }))
```

#### Fragmented Messages and Compression

Messages too large to buffer at once, or produced incrementally, can be streamed in fragments on
both `WebSocketSession` and `WebSocketClient` / `WebSocketSender`. Other data messages wait until
the fragmented message finishes, while control frames (ping, pong, close) bypass the lock. The
incremental writer sends frames uncompressed:

```rust
let mut message = session.send_fragmented(MessageKind::Binary).await?;
for chunk in chunks {
    message.write(&chunk).await?;
}
message.finish(b"").await?;
```

With the `deflate` feature, `compression(CompressionOptions::default())` enables RFC 7692
`permessage-deflate` on both server and client. Defaults are `level: 6`, `threshold: 1024`
(1 KiB), `server_no_context_takeover: true`, and `client_no_context_takeover: true`, so
compressors are pooled and idle connections hold zero compression state. Messages shorter than
`threshold` or that would not shrink are sent uncompressed, and `max_package_length` applies
after decompression as well.

#### WebSocket Client

Enable `websocket` and `client` (and add `tls` for `wss://`). `WebSocketClient` uses the same
connector pipeline as `EasyClient`:

```rust
let mut client = WebSocketClient::connect("wss://example.com/chat").await?;
client.send_text("hello").await?;
let reply = client.receive().await?; // Some(Message), or None once closed
client.close(CloseCode::NORMAL, "done").await?;
```

`WebSocketClientBuilder` also supports `.proxy(...)` (for built-in proxies with `proxy`, or any
`Connector`), `.tls(...)` (with `tls`), `.compression(...)` (with `deflate`), `.subprotocols(...)`,
and `.header(...)`. Call `client.sender()` on a connected `WebSocketClient` to obtain a cloneable
`WebSocketSender` for sending from other tasks.

#### Custom Extensions, Upgraded Transports and Standalone Codec

- Register custom RFC 6455 extensions with `extension(factory)` (`WebSocketExtensionFactory`);
  negotiated extensions on a connection must own distinct `RsvBits`.
- When an upstream HTTP component already completed the upgrade, adopt the connection with
  `serve_upgraded` and `WebSocketUpgrade::server().buffered(tail)`, supplying any read-ahead
  bytes and negotiated subprotocol or extensions. This preserves `transport_key` and fires
  `on_connected` immediately without waiting for the peer's first frame.
- For standalone WebSocket framing without `WebSocketServer`, configure
  `WebSocketUpgrade::server()` or `WebSocketUpgrade::client()`, add `.extension(...)` and
  `.compression(...)` in negotiated order, and call `.build_codec()` (`WebSocketCodec`) or
  `.into_stream(io)` (`WebSocketStream`). When a custom message extension is active, send
  complete messages via `WebSocketCodec::encode_fragmented` or
  `WebSocketStream::send_fragmented`; `WebSocketSession::send_fragmented` returns `Unsupported`.
- `WebSocketBuilder` also supports `listener_factory`, `configure_listeners` (applied to the
  final listener list at `build()`), `connection_factory`, `session_store`, and
  `package_handling_scheduler`. The scheduler sees only complete text and binary messages via
  `task.package().message()`, while handshakes, control frames, and incomplete fragments bypass
  it.

### HTTP/1.1 and Server-Sent Events

#### Request and Response Basics

Enable the `http` feature. `HttpFilter` (like SuperSocket's `SuperSocket.Http`, configured via
`HttpOptions` with default `max_head_size: 16 KiB`) decodes keep-alive and chunked HTTP/1.1
connections into `HttpRequest`s (body included, counting toward `max_package_length`), and
`HttpSessionExt::respond` writes `HttpResponse`s. It is designed as a lightweight HTTP layer for
services that speak HTTP alongside custom protocols (health checks, metrics, push streams), not a
full web framework:

```rust
use supersocket::http::{HttpFilter, HttpResponse, HttpSessionExt, SseEvent, SseOptions};

Server::builder(HttpFilter::default)
    .on_package(async |session, request| {
        match (request.method(), request.path()) {
            ("GET", "/health") => session.respond(&request, HttpResponse::ok().text("ok")).await?,
            ("GET", "/events") => {
                let options = SseOptions::default().keep_alive(Duration::from_secs(15));
                let events = session.start_sse(options).await?;
                tokio::spawn(async move {
                    let _ = events.send(&SseEvent::new("hello").event("greeting")).await;
                });
            }
            _ => session.respond(&request, HttpResponse::new(404).text("not found")).await?,
        }
        Ok(())
    })
```

#### Response Semantics and RFC 9112 Rules

- `respond` negotiates keep-alive automatically when both request and response allow it; call
  `.keep_alive(false)` on `HttpResponse` to close after sending.
- Ordinary fixed-length responses always emit the actual body length and final keep-alive
  decision even if conflicting headers were supplied.
- When `Content-Type` is set more than once, the last value wins; SSE responses always use
  `text/event-stream`.
- `HEAD` responses omit the body; `1xx` and `204 No Content` responses omit the body,
  `Content-Length`, and `Transfer-Encoding`; `304 Not Modified` responses omit the body while
  preserving any explicit `Content-Length`.
- Requests with ambiguous body framing (such as `Transfer-Encoding` combined with
  `Content-Length`, or empty framing headers) are rejected per RFC 9112.

#### Streaming Responses

Call `session.respond_stream(&request, response).await?` (or `start_stream`) to begin a
close-delimited streaming response and obtain a cloneable `HttpStreamWriter` supporting `write`,
`try_write`, `write_with`, `try_write_with`, and `end()`. `respond_stream` respects `HEAD`,
requires a completed handshake, and permanently stops further HTTP request dispatch on the
connection. Dropping the last `HttpStreamWriter` closes the connection.

#### Server-Sent Events (SSE)

Start an SSE stream immediately with `session.start_sse(options)` or
`session.start_sse_with(response, options)`, or create an unstarted writer first with
`session.sse_writer(options)` and start it later via `start()` or `start_with(response)`.
Configure `SseOptions` with `.keep_alive(interval)` (heartbeat sent only while idle;
`Duration::ZERO` disables heartbeats), `.header(...)`, and `.retry(...)`, and construct events
with `SseEvent::new(data)` (`.event(...)`, `.id(...)`, `.retry(...)`).

SSE requires a completed handshake and stops further HTTP request dispatch while still detecting
peer disconnects. Use the default serial package handling so pipelined requests cannot start
early. Unlike `HttpStreamWriter`, dropping an `SseWriter` does not close the session — call
`.close()` explicitly or wait for the peer to disconnect.

## Client

### EasyClient

Enable the `client` feature. `EasyClient` reuses the server's pipeline filters and batched send
queue.

Pull packages one at a time:

```rust
let mut client = EasyClient::builder(LineFilter::default)
    .connect("127.0.0.1:4040")
    .await?;
client.send("hello\r\n").await?;
let reply = client.receive().await?; // Some(TextPackage), or None once closed
```

Or dispatch incoming packages in a background task and interact through the returned
`ClientSender`:

```rust
let sender = client.start_receive(async |sender, package| {
    let _ = sender.send(format!("got {}\r\n", package.text)).await;
});
sender.close().await; // drains queued bytes for up to `close_timeout`
```

To begin closing without waiting immediately, call `sender.start_close()` and later await
`sender.closed()`. Dropping the last client/sender handle also initiates closing. Because the
send queue can accept bytes before a transport write fails, await `sender.closed()` and inspect
`sender.close_reason()` (`ClientCloseReason`: `LocalClosed`, `Eof`, `ReadError`, `WriteError`,
`SendTimeout`, `CloseTimeout`, `ProtocolError`, `PackageTooLarge`, or `Panicked`).

`ClientSender` supports `try_send`, `send_with`, `try_send_with`, `send_last` (queues final data
without waiting and seals the send queue against further sends while keeping receive open), and
`supersocket::send_fmt!`. Inside a send encoder you may call `is_closed()` and `start_close()`,
and the writer still drains the current encoding if it succeeds; avoid nested sends because the
encoder holds the queue lock. Use `client.typed_sender(encoder)` or `typed_sender_shared` to
obtain a reusable `TypedClientSender<T>` whose outbound package type can differ from the incoming
type `P`.

`ClientOptions` defaults to `max_package_length: 1 MiB`, `receive_buffer_size: 4 KiB` (setting
`0` selects the 4 KiB default), `send_buffer_limit: 64 KiB`, `connect_timeout: 10s`,
`close_timeout: 5s`, and `send_timeout: None`.

### Connector Chains, Proxies and Custom Transports

Connections are established by a chain of `Connector`s (like SuperSocket's `IConnector`): the
first opens the underlying stream, and subsequent connectors wrap it.

```rust
EasyClient::builder(LineFilter::default)
    .proxy(Socks5Connector::new("127.0.0.1:1080")?.credentials("user", "secret")) // feature "proxy"
    .tls(TlsConnector::new()) // feature "tls"; Mozilla roots by default
    .connect("example.com:443")
    .await?;
```

`HttpConnector` (HTTP CONNECT) and `Socks4Connector` (including SOCKS4a for hostnames) work the
same way, and any `Connector` (such as `GzipConnector` with `gzip`) can be layered via
`.connector(...)`.

Use `.transport(opener)` to replace the default `TcpConnector` (for example with `KcpConnector`
or `QuicConnector`). Layers added with `.connector(...)` still wrap the resulting stream in
order. Setting both `.transport(...)` and `.proxy(...)` fails immediately with `InvalidInput`
before dialing. Builder options `local_addr` and `no_delay` apply only to default TCP; configure
custom socket options on your opener directly.

`ConnectorChain` composes multiple connectors into one `Connector` (like SuperSocket's
`ConnectorBase` + `BuildConnectors`): for instance,
`ConnectorChain::new(TcpConnector::new()).then(TlsConnector::new())` can be returned from
`ProxyConnector::create_default_connector` to reach an HTTPS proxy. Proxy implementations follow
SuperSocket's `SuperSocket.Client.Proxy`: `ProxyConnector` runs `validate_target`, opens the
connection to the proxy via `create_default_connector`, and delegates the handshake to
`connect_proxy` over a `ProxyConnection` (which reuses pipeline filters, `next_filter`,
`receive_step`, and `detach()`, built on `supersocket::connection`'s `PackageReader::into_parts()`
and `Rewind` to preserve any bytes already read past the proxy reply). `EasyClient` itself does
not expose a `detach()` method; for client-side connection handover outside a proxy handshake,
use the `supersocket::connection` detach primitives shown in
[External Connections and Protocol Handover](#external-connections-and-protocol-handover).

A `ClientBuilder` is cloneable and reusable for reconnect loops or connection pools; a fresh
pipeline filter is created for each connection.

### UDP Client

Plain UDP clients require only the `client` feature (the server-side `UdpListener` uses the
separate `udp` feature):

```rust
use supersocket::client::{DatagramFilter, UdpClient};

let mut client = UdpClient::builder(DatagramFilter::default)
    .connect("127.0.0.1:4040")
    .await?;
client.send(b"hello").await?;
let reply = tokio::time::timeout(std::time::Duration::from_secs(2), client.receive()).await??;
```

Each send transmits exactly one UDP datagram without coalescing or splitting, and oversized sends
fail immediately before touching the socket. `DatagramFilter` yields every received datagram
verbatim, including empty (0-byte) datagrams. `UdpClientOptions` defaults `max_datagram_size` and
`max_send_size` to `65_535` bytes, `connect_timeout` to `10s`, and `send_timeout` to `None`.
`close(&self)` is synchronous, and `UdpClient::typed_sender` / `typed_sender_shared` return a
`TypedUdpClientSender<T>` bound to a `PackageEncoder`.

## Configuration and Multi-Server Hosting

### Loading ServerOptions

Enable the `config` feature. `ServerOptions::load` reads TOML or JSON based on file extension.
Every field has a default, lenient parsing accepts strings for numbers and `"30s"` or raw seconds
for durations, and `SUPERSOCKET__*` environment variables override file values:

```toml
name = "echo"
package_handling_timeout = "10s"
idle_session_timeout = "5m"
package_handling = { concurrent = { max_in_flight = 16 } }

[[listeners]]
address = "0.0.0.0:4040"

[[listeners]]
address = "0.0.0.0:4443"
tls = { cert = "cert.pem", key = "key.pem" }
```

```sh
SUPERSOCKET__LISTENERS__0__ADDRESS=127.0.0.1:4041 SUPERSOCKET__SEND_TIMEOUT=30s ./server
```

```rust
let options = ServerOptions::load("supersocket.toml")?;
Server::builder(LineFilter::default).options(options)
```

See [`crates/supersocket/examples/supersocket.toml`](crates/supersocket/examples/supersocket.toml)
and [`crates/supersocket/examples/config_server.rs`](crates/supersocket/examples/config_server.rs).

### Multi-Server Bootstrap

`Bootstrap::load_default()?` reads [`servers.json`](servers.json) from the working directory, and
`Bootstrap::load(...)` accepts any JSON or TOML file such as [`servers.toml`](servers.toml):

```json
{
  "servers": [
    {
      "name": "first",
      "server_type": "echo",
      "max_connections": 100,
      "listeners": [{ "address": "127.0.0.1:4040" }]
    },
    {
      "name": "second",
      "server_type": "echo",
      "idle_session_timeout": "5m",
      "listeners": [{ "address": "127.0.0.1:4041" }]
    }
  ]
}
```

```rust
use supersocket::{prelude::*, shutdown_signal};

let host = Bootstrap::load_default()?
    .register("echo", || {
        Server::builder(LineFilter::default).on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
    })
    .start()
    .await?;

// Startup hooks have finished; the application can keep working.
if let Some(first) = host.get("first") {
    println!("{} {:?} sessions={}", first.status(), first.addresses(), first.session_count());
}

let signal = shutdown_signal().await;
host.shutdown().await;
signal?;
```

Each entry requires a unique `name` and a registered `server_type`; the remaining fields are
`ServerOptions`. File options replace the builder's options, including TCP and Unix listeners.
Override indexed entries with environment variables such as
`SUPERSOCKET__SERVERS__0__LISTENERS__0__ADDRESS=127.0.0.1:5050`. All instances are built before
any starts, then started in file order; if any fails to start, previously started instances shut
down before the error returns.

Keep `host` alive while serving. Inspect servers with `host.servers()` or `host.get(name)`. Both
individual instances and the whole host support `stop_accepting()` and `shutdown().await`. Access
the typed server with `first.as_server::<TextPackage, ()>()` (returns `None` on a type mismatch)
to inspect sessions, push messages, or close connections.

### Hot Reload and Persistent Runtime Changes

`ServerHost` polls the config file every `1s` by default for both TOML and JSON and reapplies the
environment overrides captured at startup. Adjust polling with
`.reload_interval(Duration::from_secs(5))`, or pass `Duration::ZERO` for manual reloads only.
Writing `servers = []` (or `{"servers":[]}`) stops all running instances while continuing to
watch the file.

- Reloads match instances by `name`. Existing connections pick up compatible runtime option
  updates without disconnecting, while replaced instances stop accepting and shut down once their
  last connection finishes. Reordering entries is a no-op.
- Removing a name from the file closes all of its connections. Renaming a server in the file acts
  as removing the old service and adding a new one; use `host.update` to rename in place without
  disconnecting clients.
- Old and new generations share the same `max_connections` budget: lowering it lets existing
  connections stay open and resumes admitting waiting peers once the count drops below the new
  limit.
- New listeners begin accepting only after every replacement is ready, so startup hooks should
  not wait on replies from a newly bound listener. Invalid files, unknown `server_type`s, or bind
  failures leave existing servers untouched; fix the file or call `host.reload().await?` to
  retry.
- A replacement takes over a fixed TCP address or Unix socket path seamlessly. Changing
  bind-only settings (`backlog`, `reuse_port`, or TCP socket buffer sizes) on the same address
  requires releasing and rebinding it first. Replacements using port `0` bind a fresh port.

Successful `host.add`, `host.update`, and `host.remove` calls persist changes back to the
original TOML or JSON file before returning, using atomic same-directory temporary file
replacement (requiring write access to both the file and its directory). Startup or save failures
leave existing servers in place. Environment overrides are never written back to disk. TOML
preserves comments and formatting, whereas JSON reformats the file. Run updates on the original
Tokio runtime with a single writer per file: external edits trigger a conflict (call
`host.reload().await?` first), edits that conflict with environment overrides or removals that
shift indexed overrides onto another server are rejected, concurrent updates return
`BootstrapError::Busy`, and both `host.stop_accepting()` and `host.shutdown().await` stop
watching and reject further mutations.

`host.update` looks up an instance by its current name and hands a copy of its effective settings
to your closure, letting you update multiple fields, rename via `config.options.name`, or switch
`config.server_type` in one step without waiting for old clients to disconnect. A no-op returns
the existing handle without rewriting the file:

```rust
let first = host.update("first", |config| {
    config.options.max_connections = Some(200);
    config.options.max_package_length = 8192;
    config.options.idle_session_timeout = Some(std::time::Duration::from_secs(300));
}).await?;
assert_eq!(first.options().max_connections, Some(200));
```

Inside a handler, `session.server().current_options()` returns a snapshot of the latest committed
options (call it again to observe later changes), whereas `session.server().options()` returns
the original options of the instance that accepted the connection:

| Setting | Effect on existing connections |
|---|---|
| `max_package_length`, `receive_buffer_size` | Subsequent reads use the new settings. A package already being decoded can finish under its original limit before a smaller limit takes effect. |
| `package_handling`, `package_handling_timeout` | Newly dispatched packages use the new policy. Running handlers keep their deadlines. Switching to serial waits for concurrent handlers to finish. |
| `idle_session_timeout`, `clear_idle_session_interval` | Enable, adjust or disable idle checks. Idle time still counts from the last send or receive. |
| `send_buffer_limit`, `send_timeout` | Waiting sends and stalled writes observe the new limits. Timeout changes preserve partial writes and the original start time. |
| `close_timeout` | The next shutdown of a session uses the new deadline. |
| Listener address, socket settings, TLS, handshake timeout, registered type | Apply to new connections. Existing connections keep their transport, protocol and handlers. |

An update never forces a disconnect, although exceeding a tighter package limit or timeout can
still close an offending session.

`host.get(name)` returns the current instance whose `session_count()` spans both active and
draining generations, while `first.as_server::<TextPackage, ()>()` accesses only the current
generation. Inspect `first.draining()` to find older generations still serving clients or running
shutdown hooks; call `shutdown().await` on them from a management task to retire old protocol or
security settings immediately without risking a session waiting on itself. Shutting down the
current instance or removing the service closes all of its connections across both current and
draining generations.

Add, remove, or reload instances at runtime:

```rust
let options = ServerOptions {
    name: "third".into(),
    listeners: vec![supersocket::ListenOptions::new("127.0.0.1:4042")],
    ..ServerOptions::default()
};
let third = host.add("echo", options).await?;
println!("{:?}", third.addresses());
host.remove("third").await?;
host.reload().await?;
```

Run the interactive [console example](crates/supersocket/examples/bootstrap.rs) from the
repository root:

```sh
cargo run --example bootstrap --features config
cargo run --example bootstrap --features config -- servers.toml
```

Connect a client to port `4040`, then try `status`, `send "first" hello`, `drain first`, and
`stop first` (port `4041` remains active), or `add "third" 127.0.0.1:4042`, `remove third`,
`reload`, and `quit`. Enter these commands one at a time to change the first TCP address and
package limit, set and clear a connection limit, and rename the instance:

```text
update "first" address 127.0.0.1:5050
update "first" max_package_length 8192
update "first" max_connections 200
update "first" max_connections none
update "first" name primary
```

`send "primary" hello` reaches clients connected both before and after the rename. `drain`,
`stop`, and `quit` affect running instances only and leave file entries intact.

## Performance and Tuning

In an echo benchmark on a Ryzen 9 9950X running Linux, with server and load generator pinned to
separate cores (4 cores, 8 threads each), supersocket-rs and SuperSocket on .NET 11 RC2 with
runtime async and server GC ran three rounds each on the same machine at the same time, averaged:

| Scenario | supersocket-rs | SuperSocket (.NET 11) |
|---|---|---|
| 1 connection, request/response | 217 K req/s, p99 5 µs | 114 K req/s, p99 49 µs |
| 100 connections, request/response | 1.94 M req/s, p99 92 µs | 1.53 M req/s, p99 187 µs |
| 1,000 connections | 2.57 M req/s, p99 0.76 ms | 1.53 M req/s, p99 1.26 ms |
| 16 pipelined requests per connection | 13.1 M req/s | 10.6 M req/s |
| Requests per CPU-second, 100 connections | 306 K | 206 K |
| Memory under load | 24–30 MB | 112–264 MB |
| Memory with 10,000 idle connections | 31 MB | 185 MB |

Idle sessions hold no read or write buffers, so an idle connection takes about 2.8 KB. Echo
measures framework overhead only; real applications spend most of their time elsewhere.

The load generator and reproduction steps live in [`tools/bench`](tools/bench). Additional
tracked reports:

- [Rust / C# full-pipeline report](tools/bench/results/2026-11-01-macos-arm64/report.md) — covers
  custom session state, connection middleware, command dispatch, and before/after filters, with
  raw samples and reproduction scripts. It runs on macOS / Apple M5 Max, so its numbers must not
  be compared directly with the Linux echo results above to infer pipeline overhead.
- [Rust hot-path optimization report](tools/bench/results/2026-11-01-rust-optimizations/report.md)
  — evaluates targeted parser and vectored-send changes on the same full-pipeline workload.

**Tail latency with thousands of busy connections**

With thousands of busy connections, Tokio's multi-thread runtime lets some requests wait for
milliseconds, so p99 latency grows far beyond the median. A busy worker polls up to 1,024 ready
I/O events at once, and the tasks they wake overflow its 256-slot local queue into the global
queue, where they wait behind thousands of others while newly woken tasks keep running first.
With the server on 6 cores, the default runtime's p99 was ahead of .NET SuperSocket's at 1,000
connections, roughly level from 1,500 to 3,000, and 10–22% behind at 5,000 and 10,000, while
delivering 1.7 to 2.3 times the throughput. Two remedies flatten tail latency, each with a
trade-off:

- A current-thread runtime and a server on each core sharing the port via
  `ListenOptions::reuse_port`. Its p99 was 2.2 to 2.8 times lower than .NET's at every connection
  count, but each server sees only its own sessions.
- A multi-thread runtime built with `max_io_events_per_tick(256)` and
  `max_io_events_per_busy_tick(61)` (Tokio 1.54 or newer). Its p99 was 1.9 to 2.5 times lower
  than .NET's at every count, at 8–32% less throughput than the default.

A [dedicated worker pool](#dedicated-worker-pool) also gives each thread a current-thread runtime
of its own, with one server and one session container, so nothing is split per core. Measured at
1,000, 5,000 and 10,000 connections, it performed like a thread per core: a p99 within about 5%
and throughput within 1.4%, which is a p99 2.1 to 2.7 times lower than .NET's at 1.7 to 2.0 times
the throughput. Against the default runtime its p99 was 1.6 to 3.1 times lower. The price is a
higher median, since every connection waits its turn (4.0 ms against 0.8 ms at 5,000
connections), and 5% less throughput at 5,000 connections and 26% less at 10,000. In a mixed
workload at 5,000 connections, the p99 of a send to another session was 3.0 times lower than on
the default runtime and that of a broadcast 2.4 times.

Do not use `global_queue_interval(1)` for this: its percentiles look better still, but it starved
some connections for seconds.

[`tools/bench`](tools/bench/README.md#tail-latency-with-thousands-of-connections) explains the
root cause, trade-offs, full measurements, and reproduction steps.

### Dedicated Worker Pool

When a saturated server handles thousands of busy connections and you want to avoid the global
queue of Tokio's multi-thread runtime without splitting the application into separate
`reuse_port` servers, pass a `WorkerPool` to `ServerBuilder::worker_pool`. Each worker runs a
`current_thread` Tokio runtime of its own on a dedicated OS thread (named
`supersocket-worker-<index>` by default; change it with `WorkerPool::builder().thread_name(...)`),
while the application keeps one server and one session container. Without `worker_pool`,
connections from the server's listeners run on the runtime that called `Server::start`, and a
connection handed to `Server::serve_connection` runs on the runtime that hands it over.

```rust
use supersocket::{WorkerPool, prelude::*};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = WorkerPool::new(4)?;

    let server = Server::builder(LineFilter::default)
        .worker_pool(pool.clone())
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .listen("0.0.0.0:4040")
        .build()?;

    server.run().await?;
    pool.shutdown().await?;
    Ok(())
}
```

With `worker_pool(pool)`:

- **Connection placement**: connections accepted by the listeners of `ServerOptions` (TCP and
  Unix, including TLS, the PROXY protocol header, stream layers and connection factories) are
  assigned to the workers in turn. A connection's task and its socket's I/O stay on that worker
  for the whole session.
- **Other transports and handed-over connections**: connections from custom `Listener`s and
  listener factories (UDP, KCP, QUIC and your own) and from `Server::serve_connection` /
  `Server::serve_connection_with_handshake` keep running on the runtime that called
  `Server::start`.
- **Where callbacks run**: accept loops, middleware `start` and `shutdown`, `on_started` and
  `on_shutdown` callbacks, and the idle session scan run on the runtime that called
  `Server::start`. Middleware
  `register_session` and `unregister_session`, `SessionState` hooks, `on_connected`, `on_closed`
  and package or command handlers run where the connection runs.
- **Shared server state**: the session container, `max_connections`, session ids and shutdown
  stay one per server across all workers, so broadcasts and lookups by id or key reach every
  session.
- **Pool lifetime and sharing**: `Server::start` fails with `Error::WorkerPool` if the pool is
  already closed or has failed. A started server keeps the pool alive until its shutdown has
  finished and never closes it; several servers may share one pool by cloning `WorkerPool`. A
  connection on a worker that is taken over with `Session::detach` also keeps the pool alive
  until it is dropped.
  Shut down every server that uses the pool before calling `pool.shutdown().await` (or
  `pool.close()`).
- **The starting runtime**: the runtime that calls `Server::start` runs the accept loops and
  finishes the shutdown, so it must outlive the server. If it is dropped while the server runs,
  the server closes its sessions, and middleware `shutdown` and `on_shutdown` may not run.
- **Worker failure**: if a worker thread exits unexpectedly, the pool is marked failed
  (`is_failed()` / `failed().await`) and every server using it shuts down. The sessions that ran
  on that worker leave the container, but their tasks are dropped rather than finished, so
  `unregister_session`, `SessionState::on_closed` and `on_closed` do not run for them.
- **What changes for handlers**:
  - A blocking or CPU-heavy handler stalls every other connection on its worker, since no other
    thread takes over; move blocking work away (for example with `tokio::task::spawn_blocking`).
  - `tokio::task::block_in_place` panics on a worker: `current_thread` runtimes do not support
    it.
  - A task started with `tokio::spawn` inside a handler runs on the same worker and is dropped
    when the pool's threads stop.
  - Connections never move between workers, so an uneven load stays uneven.
  - Sending to a session on another worker costs a wake-up across threads, and the woken
    session waits in that worker's global queue. A busy worker checks the queue every 8 tasks,
    instead of the 31 that Tokio uses for a `current_thread` runtime, so a broadcast does not hold
    up the sessions of other workers for long.
  - The pool's threads run in addition to the threads of the caller's own runtime.

## Roadmap

- A run of the Autobahn test suite

## License

[Apache License 2.0](LICENSE). supersocket-rs is an independent implementation following the
architecture of [SuperSocket](https://github.com/kerryjiang/SuperSocket) by Kerry Jiang and
contributors; see [NOTICE](NOTICE) and [CHANGELOG.md](CHANGELOG.md).
