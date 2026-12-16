# supersocket-rs

[中文](README.CN.md)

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

> **Status:** early development, not yet published to crates.io. The API may still change.
> Requires Rust 1.85 or later.

## Features

- **Pipeline filters** cut byte streams into packages: lines, terminators, fixed size, fixed
  header with a length field, begin/end marks, or your own. A filter can switch the connection
  to another filter mid-stream.
- **Sessions** are cheap handles you can clone into other tasks to send from anywhere. Attach
  typed per-session state, or arbitrary data through extensions.
- **Commands** dispatch packages by key, with filters that run before and after commands,
  packages of any type mapped to keyed ones, and commands whose body is JSON.
- **Middleware** sees sessions come and go and can reject them.
- **Serial or concurrent** package handling per session, with a handling timeout and an error
  handler that decides whether a failing session stays open. A panicking handler is caught and
  reported to the error handler; it never takes the server down.
- **Batched writes**: data queued while packages are handled goes out in one system call, with
  back-pressure when a peer reads slowly and an optional send timeout. `send_with` encodes a
  reply straight into the send buffer.
- **Idle sessions hold no buffers**, so many mostly idle connections stay cheap.
- **A client**, modeled on SuperSocket's `EasyClient`: it connects through a chain of
  connectors (TCP or an HTTP CONNECT, SOCKS4 or SOCKS5 proxy, then TLS) and reuses the server's
  pipeline filters and send queue.
- **WebSocket** (RFC 6455) server and client built on the same core: the handshake filter
  switches to the frame filter, and sessions count as connected once the handshake is complete.
  Fragments, pings and the closing handshake are handled for you, large messages can be sent in
  fragments; tested against tungstenite.
- **TLS** through rustls, including client certificates, **PROXY protocol** v1 and v2 behind load
  balancers, TCP keepalive and socket buffer sizes per listener.
- **Any transport**: Unix socket listeners next to the TCP ones, a `Listener` trait for
  transports of your own, connections handed over from stdin and stdout or an HTTP upgrade, and
  **stream layers** such as the built-in gzip compression around every connection. A session can
  hand its connection back for another protocol to take over.
- **UDP**: a listener that turns datagrams into sessions keyed by their sender, so filters,
  commands and middleware work over UDP too.
- **KCP** provides reliable, ordered byte streams over UDP with standard KCP or the
  SuperSocket.Kcp hello handshake.
- **QUIC**: encrypted, multiplexed streams over UDP via `quinn` and TLS 1.3 (`rustls`), where
  each bidirectional stream becomes a session and multiple clients can share one connection
  without head-of-line blocking across streams.
- **HTTP/1.1**: a request filter with keep-alive and chunked bodies, responses, and Server-Sent
  Events, for services that speak HTTP next to their own protocol.
- **Configuration** from TOML or JSON files with environment overrides, **tracing** for logs,
  graceful shutdown on Ctrl+C or SIGTERM.

## Getting started

Until the first release, depend on the repository:

```toml
[dependencies]
supersocket = { git = "https://github.com/interface95/supersocket-rs" }  # optional features: "tls", "config", "client", "proxy", "websocket", "deflate", "gzip", "codec", "command-discovery", "json", "udp", "kcp", "quic", "http"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Run the examples in `crates/supersocket/examples`:

```sh
cargo run --example echo_server        # nc 127.0.0.1 4040
cargo run --example command_server
cargo run --example discovery_server --features command-discovery
cargo run --example session_server    # custom sessions, commands and middleware together
cargo run --example custom_protocol
cargo run --example live_chat
cargo run --example tls_echo_server --features tls
cargo run --example config_server --features config
cargo run --example bootstrap --features config         # manage several servers by name
cargo run --example echo_client --features client     # with echo_server running
cargo run --example proxy_client --features proxy -- 127.0.0.1:1080 example.com:80
cargo run --example websocket_echo_server --features websocket
cargo run --example websocket_chat --features websocket
cargo run --example websocket_client --features websocket,client   # with websocket_echo_server running
cargo run --example udp_echo_server --features udp     # nc -u 127.0.0.1 4040
cargo run --example kcp_echo_server --features kcp
cargo run --example kcp_echo_client --features kcp,client  # with kcp_echo_server running
cargo run --example quic_echo_server --features quic
cargo run --example quic_echo_client --features quic,client  # with quic_echo_server running
cargo run --example http_server --features http        # curl -N http://127.0.0.1:8080/events
cargo run --example switch_protocol    # the first line chooses TEXT or BINARY
cargo run --example stdio_server       # commands on standard input and output
```

## Guide

### Pipeline filters

| Filter | Framing | Package |
|---|---|---|
| `LineFilter` | lines ending with `\r\n` | `TextPackage` |
| `CommandLineFilter` | `KEY arg1 arg2\r\n` | `CommandPackage` |
| `TerminatorFilter` | any terminator | your type |
| `FixedSizeFilter` | fixed size | your type |
| `FixedHeaderFilter` | header carrying the body length | your type |
| `BeginEndMarkFilter` | begin and end marks | your type |
| `TransparentFilter` | none | `Bytes` |

For a binary protocol with a fixed header, implement `FixedHeaderProtocol`:

```rust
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

For staged protocols, implement `PackagePartsProtocol` and run it with
`PackagePartsFilter::new(protocol)`. Readers share a partial package across calls.
Return `PartStep::NeedMore` to wait, `Next` to change stages and `Complete` to finish.
`max_package_length` counts bytes across all stages. `max_transitions` bounds successive
stage changes that consume no bytes. A whole package must consume at least one byte.

Anything else implements `PipelineFilter` directly. Returning a filter from `next_filter`
switches the connection to it, which is how a protocol upgrade works. In the
[`switch_protocol`](crates/supersocket/examples/switch_protocol.rs) example, the first line of a
connection chooses between a text and a binary protocol for the rest of it.

The decoders of the built-in filters may be closures with state, such as a text encoding. With
the `codec` feature, `CodecFilter` runs any `tokio_util::codec::Decoder`, such as
`LengthDelimitedCodec`, as a pipeline filter. At EOF the adapter calls `decode_eof` until it
returns no more packages. Custom filters can implement `PipelineFilter::filter_eof`. The default
discards an incomplete package.

Use `Server::builder_with_context` to choose framing per connection. The server creates the
session state first. The factory can read `ctx.session_id()`, `ctx.connection()` and
`ctx.state::<S>()`. For different filter types producing the same package `P`, implement
`FilterFactory<P>` and use `Server::builder_with_factory`. The initial filter and every filter
selected by `next_filter` receive the same session state through `PipelineFilter::set_context`.

```rust
Server::builder_with_context(|ctx| {
    let end = if ctx.connection().local_addr().port() == 4040 { "##" } else { "\r\n" };
    TerminatorFilter::new(end, TextPackage::decode)
})
```

### Commands and filters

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

A `CommandFilter` implements `on_executing` (return `false` to skip the command) and
`on_executed`, which receives the command's result.

Use `commands.filter_with(project, after)` to associate metadata with one invocation.
Before the command takes ownership of the package, `project` returns `Some(state)` or
`None` to skip execution. `after` receives the same state and the result. For one command,
use `command.with_projected_filter(project, after)`. For asynchronous hooks, implement
`CommandContextFilter` and install it with `filter_with_context` or `with_context_filter`.

Packages of any type can be dispatched once a mapper has turned them into keyed packages, like
SuperSocket's `UseCommand` with an `IPackageMapper`. With the `json` feature, a command's body
can be JSON, decoded before the command runs, like `JsonAsyncCommand<T>`:

```rust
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

### Command discovery

Enable `command-discovery` and annotate the `Add` and `Secret` structs from the example above.
Keep their `AsyncCommand` implementations. The server can now register commands by group at startup.

```rust
use supersocket::prelude::*;

#[command]
struct Add;

#[command(group = "admin", filter = RequireLogin)]
struct Secret;

Server::builder(CommandLineFilter::default).commands(|commands| {
    commands.discover().discover_group("admin").filter(Timing);
})
```

`discover()` loads only ungrouped commands. `discover_group("admin")` loads only that group.
Groups select commands and provide no authorization. Use `add` in the same closure for commands
that need dependencies. Duplicate keys panic during configuration. Discovery sees only modules
compiled and linked into the program, so declare new modules with `mod` as usual.
If commands live in a separate crate that the binary does not otherwise reference,
bring it into the build with `use my_commands as _;`.
See the [runnable example](crates/supersocket/examples/discovery_server.rs).

The defaults are `CommandPackage` and session state `()`. Set other types with
`#[command(package = MyPacket, state = MyState)]`. Both types must match for registration.
Commands with fields need `Default`. Set `key = "SUM"` to override the registration key.
With the corresponding features enabled, use `#[command(json)]` for `JsonCommand`,
`#[command(websocket)]` for `WebSocketCommand` or both flags for `JsonWebSocketCommand`.

### Sessions

A `Session` is a cheap handle: clone it into other tasks and call `send` from anywhere. Data
from concurrent sends is never interleaved. Per-session state is a type implementing
`SessionState`; its fields are reachable directly on the session:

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
    .session::<Chatter>() // before handlers and commands
```

`session.server().sessions()` lists the connected sessions, for example to broadcast.
`session.extensions()` stores data by type, handy for middleware. Shared services registered
with `.service(value)` are reachable through `session.server().service::<T>()`. A task spawned
for a session can wait for `session.closed()` to stop with it.

Broadcasts should not wait for the slowest client: `try_send` queues data when there is room and
fails with `WouldBlock` otherwise, and `for_each` visits the sessions without taking a snapshot:

```rust
session.server().sessions().for_each(|other| {
    let _ = other.try_send(&line); // a client that stopped reading is skipped
});
```

Session state is created with `Default` by `.session::<S>()`, or from the connection, such as
its address or TLS client certificate, by `.session_with(|connection| S { .. })`.

After choosing the state type, use `.session_store(store)` to replace the default in-memory
store. A `SessionStore<S>` provides synchronous insert, removal, lookup by ID and iteration.
Keep blocking I/O out of these calls. The server manages publication, counts and cleanup.
`sessions().find(...)` takes a snapshot before calling your predicate, so it can look up other
sessions. Use `for_each` for a quick pass that never calls back into the container.
After authenticating a connected session, call `session.bind_key(device_id)` to look it up with
`server.info().sessions().get_by_key(device_id)`. Each session can own one key. The latest
binding wins and closing the previous owner leaves the new binding intact. Call
`session.unbind_key()` to release it explicitly.

`send_with` encodes a reply straight into the send buffer, like SuperSocket's `SendAsync` with a
`PipeWriter` action, and `send_fmt!` formats one there without a `String` in between.
`session.status()` tells whether a session is connecting, connected, closing or closed.

```rust
session.send_with(|buf| encoder.encode(&reply, buf)).await?;
send_fmt!(session, "OK {} items\r\n", items.len()).await?;
```

### Package handling, errors and timeouts

```rust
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

By default the packages of a session are handled one at a time, in order. In concurrent mode up
to `max_in_flight` packages of a session run at the same time on the runtime's worker threads.
Once the session starts closing, `on_error` may be skipped or cancelled while waiting for a reply
to enter the send queue. Use a drop guard for cleanup that must always run.

Install a shared `PackageHandlingScheduler` with `.package_handling_scheduler(policy)`, for
example to limit active handlers across all sessions. Inspect `task.session()` and
`task.package()`, then call `task.run().await` to execute the handler once. Handshake packages
bypass the scheduler. Waiting and handling share `package_handling_timeout`. Closing a session
cancels queued work. In concurrent mode packages can reach the scheduler out of order.

`idle_session_timeout` closes sessions that neither received nor sent anything for that long, so
a session that only pushes data, such as a Server-Sent Events stream, stays open.
`session.last_received_time()` and `last_sent_time()` tell the two apart.
An empty send or an encoder that appends no bytes leaves the idle timer unchanged.

Use `on_error_with_context(extract, handler)` in place of `on_error` when errors need a
request ID. The extractor borrows the package before scheduling. Its result belongs to
one invocation, even if commands with the same key finish out of order. The handler
receives the session, the error and the captured value. Extract only the fields you need.

### Accepting connections, limits and shutdown

```rust
Server::builder(LineFilter::default)
    .on_accept(|connection| !banned(connection.remote_addr().ip())) // before TLS, costs nothing
    .configure(|options| {
        options.max_connections = Some(10_000); // limits connections being served
        options.handshake_timeout = Duration::from_secs(10); // from admission to connected
    })
```

At the connection limit, each listener holds at most one accepted socket waiting for a slot;
further connections wait in the listen backlog. Once a slot is available, `handshake_timeout`
covers the PROXY protocol header, the TLS handshake, stream layers and a protocol handshake.
While listeners bind and middleware starts, `server.status()` returns `ServerStatus::Starting`.
`serve_connection()` accepts connections only after startup succeeds. If shutdown interrupts
startup, `shutdown()` waits for rollback. Closing a session cancels pending `on_connected`
callbacks, so use `Drop` guards for resources held across an `await`.

For a rolling restart, `stop_accepting()` closes the listeners while existing sessions finish.
`serve_connection()` still accepts connections while draining. `run_until(signal)` runs the
server until a future of your own completes. Other tasks can clone a `Server` handle to check
its status or request shutdown.

`session.server().status()` reads the same lifecycle state as `server.status()`.
`session.close_reason()` returns the first recorded reason. During shutdown, `closed().await`
can wake before that reason is recorded.

`on_started` callbacks run in registration order after listeners start. `start()` schedules
them and returns. `start_async().await` also waits for them. Shutdown cancels pending startup
callbacks. After sessions and middleware stop, `on_shutdown` callbacks run in reverse order.
All shutdown callers wait for them. Give long cleanup operations their own time limits
and avoid waiting for the same server to stop inside a callback.

### Client

Enable the `client` feature. An `EasyClient` cuts what the server sends into packages with a
pipeline filter, the same ones the server uses:

```rust
let mut client = EasyClient::builder(LineFilter::default)
    .connect("127.0.0.1:4040")
    .await?;
client.send("hello\r\n").await?;
let reply = client.receive().await?; // Some(TextPackage), or None once closed
```

Or hand every package to a handler running in the background, and keep the returned sender for
sending and closing:

```rust
let sender = client.start_receive(async |sender, package| {
    let _ = sender.send(format!("got {}\r\n", package.text)).await;
});
sender.close().await; // sends what is queued first, for up to `close_timeout`
```

To start closing immediately and wait later, call `sender.start_close()` and then
`sender.closed().await`. Dropping the last sender also starts the closing process.
You can call `is_closed()` and `start_close()` inside a send encoder. The writer drains the
current encoding if it succeeds. Avoid nested sends because the encoder holds the queue lock.
A client `receive_buffer_size` of zero uses the 4 KiB default.

The connection is built by a chain of connectors, like SuperSocket's `IConnector`: the first
one opens it, later ones wrap it.

Use `.transport(opener)` to replace the default TCP connector. Layers registered with
`.connector(...)` still wrap the resulting connection in order. Setting both `.transport(...)`
and `.proxy(...)` returns `InvalidInput` before dialing. The builder's `local_addr` and
`no_delay` apply only to default TCP. Configure custom socket options on the opener itself.

```rust
EasyClient::builder(LineFilter::default)
    .proxy(Socks5Connector::new("127.0.0.1:1080")?.credentials("user", "secret")) // feature "proxy"
    .tls(TlsConnector::new()) // feature "tls"; Mozilla roots by default
    .connect("example.com:443")
    .await?;
```

`HttpConnector` (CONNECT) and `Socks4Connector` (with SOCKS4a for host names) work the same way,
and anything implementing `Connector` can be added with `.connector(...)`. A `ConnectorChain` is
the chain itself as one `Connector`, like SuperSocket's `ConnectorBase` linked through
`NextConnector` and built by `BuildConnectors`: `ConnectorChain::new(TcpConnector::new())
.then(TlsConnector::new())` is what a `ProxyConnector`'s `create_default_connector` returns to
reach an HTTPS proxy.

The proxy connectors are laid out like SuperSocket's `SuperSocket.Client.Proxy`.
`ProxyConnector` plays the part of `ProxyConnectorBase`: it opens the connection to the proxy
(`create_default_connector`, a `TcpConnector` by default) and leaves the handshake to
`connect_proxy`. The handshake runs on a `ProxyConnection`, which sends requests, cuts the replies
with a pipeline filter (SOCKS5 switches filters from step to step with `next_filter`) and finally
detaches the connection, keeping whatever the proxy already sent past its reply. A connector for
another kind of proxy implements `ProxyConnector` the same way.

A `ClientBuilder` can be kept and cloned to connect again, for reconnecting or a pool; the
pipeline filter is created for each connection.

The queue can accept data before a transport write fails. Await `sender.closed()`,
then check `sender.close_reason()` to distinguish EOF, local close and I/O failures.
`client.typed_sender(encoder)` binds one encoder to a reusable sending handle. Its
outgoing package type can differ from the incoming type.

Plain UDP clients require the `client` feature. A server listener uses the separate
`udp` feature. This example receives the bytes of a single reply with a deadline.

```rust
use supersocket::client::{DatagramFilter, UdpClient};

let mut client = UdpClient::builder(DatagramFilter::default)
    .connect("127.0.0.1:4040").await?;
client.send(b"hello").await?;
let reply = tokio::time::timeout(std::time::Duration::from_secs(2), client.receive()).await??;
```

### WebSocket

Enable the `websocket` feature. The WebSocket server runs on the same core: its first pipeline
filter reads the HTTP upgrade request and switches to the frame filter, and a session counts as
connected once its handshake is complete, so broadcasts never reach a connection that is still
upgrading. Listeners with TLS give `wss://`.

Use `listener_factory` to defer listener creation and `commands.add_filtered(command, filter)`
to filter a single command. `extension(factory)` registers a `WebSocketExtensionFactory`
that negotiates an extension per handshake. Negotiated extensions must own distinct RSV bits.

If an upstream component already completed the HTTP upgrade, use `serve_upgraded` with
`WebSocketUpgrade::server().buffered(tail)`. Supply any frame bytes already read and
the negotiated protocol and extensions. The connected callback can run before the peer sends
a frame, and the original `transport_key` is preserved. For standalone frame processing, choose the
local role with `server()` or `client()` and call `build_codec()`. Add `extension` and
`compression` in negotiated order. With a custom message extension, use `encode_fragmented`
or `WebSocketStream::send_fragmented` for a complete message. The incremental writer from
`WebSocketSession::send_fragmented` returns `Unsupported` in this case.

`WebSocketBuilder` also accepts a connection factory, a session store and a package scheduler.
It applies `configure_listeners` to the final listener list at build time. The scheduler sees
only complete text and binary messages via `task.package().message()`. The protocol layer handles
handshakes, control frames and incomplete fragments.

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

Send a welcome message from `on_connected`. Sending during handshake validation returns
`NotConnected`. `session.close(CloseCode::NORMAL, "bye")` starts the closing handshake and wakes
tasks waiting on `closed()`. Shutting the server down sends 1001 (going away) to every client. `max_package_length` limits both frames and
messages joined from fragments. `ping_interval` pings every client and `pong_timeout` closes
those that stay silent. Both must be positive. With only a pong timeout, the interval defaults
to half of it. Building fails if the resulting interval is zero or exceeds the clock range.

```rust
WebSocketServer::builder()
    .ping_interval(Duration::from_secs(30))
    .pong_timeout(Duration::from_secs(90))
```

Text messages can be dispatched to commands, like SuperSocket's `UseCommand` for WebSocket: the
first word of a message is the key and the rest are the arguments. A subprotocol can have handlers
of its own, like `UseWebSocketMessageHandler(protocol, ..)`; the first subprotocol a client also
offers is chosen for its connection:

```rust
WebSocketServer::builder()
    .commands(|commands| {
        commands.add(Add); // a `WebSocketCommand<CommandPackage>`: "ADD 1 2" is answered with "3"
        commands.add(Json(Join)); // feature "json": a `JsonWebSocketCommand`, "JOIN {\"room\": \"lobby\"}"
    })
    .subprotocol("chat", |chat| chat.on_message(broadcast))
    .subprotocol("calc", |calc| calc.commands(|commands| { commands.add(Add); }))
```

A message too large to hold in memory, or produced over time, is sent in fragments. Other
messages wait until it is finished; pings, pongs and close frames do not:

```rust
let mut message = session.send_fragmented(MessageKind::Binary).await?;
for chunk in chunks {
    message.write(&chunk).await?;
}
message.finish(b"").await?;
```

With the `deflate` feature, `compression(CompressionOptions::default())` offers per-message
compression (RFC 7692 `permessage-deflate`), which browsers and most libraries accept. By
default neither side keeps a compression window between messages, so an idle connection holds
no compression state and compressors come from a pool while a message is compressed. Messages
below `threshold` (1 KiB) and ones that would not shrink are sent as they are, and
`max_package_length` applies to a message after decompression too.

With the `client` feature as well, `WebSocketClient` connects through the same connectors as
`EasyClient`, so proxies and `wss://` work the same way:

```rust
let mut client = WebSocketClient::connect("wss://example.com/chat").await?;
client.send_text("hello").await?;
let reply = client.receive().await?; // Some(Message), or None once closed
client.close(CloseCode::NORMAL, "done").await?;
```

The server uses two core features that serve other protocols too: a `PackageHandler` type,
whose `closing` hook can queue a goodbye message, and `ServerBuilder::require_handshake`, which
keeps a session out of the session container and holds back its connected handlers until the
handler calls `session.complete_handshake()`.

### Middleware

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

Sessions connect concurrently, so a limit keeps its own count rather than reading
`session_count()`.

### Custom sessions, commands and middleware together

[`session_server.rs`](crates/supersocket/examples/session_server.rs) combines these extension points
in a runnable server using composition and traits. No optional features are required:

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

### TLS

Enable the `tls` feature and give a listener a PEM certificate chain and private key:

```rust
.configure(|options| {
    options.listeners.push(ListenOptions {
        tls: Some(TlsOptions::new("cert.pem", "key.pem")),
        ..ListenOptions::new("0.0.0.0:4443")
    });
})
```

The handshake runs in the connection's own task, so slow clients never hold up accepting, and
it is limited by `handshake_timeout` together with the other steps of setting up a connection.

To require client certificates, add the authorities they must chain to; the session then
tells which certificate a client sent:

```rust
let tls = TlsOptions {
    client_ca: Some("clients.pem".into()),
    client_auth_optional: false, // true also accepts clients without a certificate
    ..TlsOptions::new("cert.pem", "key.pem")
};
// In a handler: session.tls_info().unwrap().peer_certificates()
```

For anything else, such as ALPN or a certificate per server name, pass a complete rustls
configuration with `TlsOptions::with_config(Arc::new(server_config))`.

### Connections behind a proxy

Behind HAProxy, nginx or an AWS Network Load Balancer that sends a PROXY protocol header, turn
it on for the listener. `session.remote_addr()` is then the client's address rather than the
proxy's, already when middleware sees the session, and `session.proxy_info()` has the rest of the
header. Connections without a valid header are closed, so enable it only where the proxy is the
only way in.

```rust
ListenOptions {
    proxy_protocol: true,                        // version 1 and 2, before TLS if both are on
    keepalive: Some(Duration::from_secs(60)),    // TCP keepalive
    socket_receive_buffer_size: Some(256 * 1024), // SO_RCVBUF; also socket_send_buffer_size
    ..ListenOptions::new("0.0.0.0:4040")
}
```

`reuse_port: true` sets `SO_REUSEPORT` before binding, so several servers, such as one per
current-thread runtime, can listen on the same address and Linux spreads new connections among
them. It applies on Unix except Solaris, illumos, Cygwin and NuttX, and is ignored elsewhere and
for Unix-socket listeners. Since every socket that sets it may bind the port, a second copy of
the server started by mistake binds as well instead of failing with `AddrInUse`, and the kernel
may hand it new connections. `ServerBuilder::configure_socket(|stream| ...)` runs on every
accepted connection for any other socket option.

### Other transports and stream layers

Listeners are not only TCP. A listener may be a Unix domain socket, from the builder or the
config file, and any transport can be a listener of its own by implementing `Listener`, like
SuperSocket's `IConnectionListener`: its connections are served like the others, within the
connection limit and the handshake timeout, and `stop_accepting()` stops it. `start()` reports
where every listener listens as a `ListenAddr`. A Unix socket file that an earlier run left
behind is replaced; one that another process still serves is not, and `start()` fails with
`AddrInUse`. The file is removed again when the listener closes.

```rust
Server::builder(LineFilter::default)
    .listen("0.0.0.0:4040")
    .listen_unix("/tmp/app.sock") // or `path = "/tmp/app.sock"` in a config file
    .listener(my_listener)        // anything implementing `Listener`
```

Use `.listener_factory(factory)` to bind at `start()`. A `ListenerFactory` or a closure
returning `io::Result<L>` creates a fresh listener on each startup attempt. Failed startup
releases those listeners and keeps pre-bound instances passed to `.listener(...)` for retry.
Addresses are reported in registration order after the built-in TCP and Unix endpoints.

Use `listener_factory_with(bind, configure)` to bind from the final `&ServerOptions`
at each startup attempt. Its `ListenerSetup` adds layers after the server-wide layers and
can replace the connection factory for just this listener.

Connections can also be handed to a running server one by one, such as stdin and stdout joined
with `tokio::io::join`, as in the [`stdio_server`](crates/supersocket/examples/stdio_server.rs)
example, or a connection an HTTP server upgraded. It becomes a session like the others:
middleware sees it, it joins the session container and shutting down closes it. A server may
have no listeners at all.

```rust
server.serve_connection(stream, ConnectionInfo::default())?; // no IP addresses on a pipe
```

A session can hand its connection back with `session.detach()`, like SuperSocket's `DetachAsync`.
Once the call succeeds, new sends and sends still waiting for queue space fail with `BrokenPipe`.
The writer drains data already accepted and the session closes with `CloseReason::Detached`.
Await the returned future from another task after the handler returns. It yields the raw
connection and any bytes read ahead, or `None` if the handover fails.
To switch protocols at the end of the current package, use serial handling or set
`max_in_flight` to 1. A higher limit allows later packages to be dispatched early.
Only unconsumed bytes are handed over.

```rust
let detaching = session.detach()?;
tokio::spawn(async move {
    if let Some(connection) = detaching.await {
        websocket_server.serve_connection(connection.into_stream(), ConnectionInfo::default())?;
    }
});
```

Stream layers wrap every connection after the TLS handshake, like SuperSocket's
`IConnectionStreamInitializer`. With the `gzip` feature, `GzipLayer` compresses connections in
both directions, and `GzipConnector` does the same on the client:

```rust
Server::builder(LineFilter::default).stream_layer(GzipLayer)
EasyClient::builder(LineFilter::default).connector(GzipConnector)
```

Implement `StreamLayer` for your own layers, such as accounting or another encryption.

Use `.listen_with` for a single port or `.configure_listeners` to customize the TCP and Unix
listeners already in the options. After TLS, global layers run first, then listener-specific
layers. A `ConnectionFactory` can then create independent read and write halves. A local factory
overrides the global one. All these steps share the handshake timeout. The global factory also
applies to custom listeners and `serve_connection`.

```rust
Server::builder(LineFilter::default)
    .listen_with("127.0.0.1:4040", |setup| setup.stream_layer(GzipLayer))
    .listen("127.0.0.1:4041")
```

### UDP

With the `udp` feature, `UdpListener` serves datagrams as sessions, like SuperSocket's
`UseUdp()`: the first datagram from a peer opens a session, later ones from the same peer are
delivered to it, and what the session sends goes back to the peer as datagrams. Which datagrams
belong together is decided by a `SessionKey`, by default the peer's address, like SuperSocket's
`IUdpSessionIdentifierProvider`. Peers never say goodbye on UDP, so set `idle_session_timeout`
to close sessions that went silent.

Call `.expose_key()` after `.keyed_by(...)` to read a routing key of type `T` through
`ConnectionInfo::transport_key::<T>()` in the factories. The key may come from the peer.
Authenticate it before binding an application identity.

A task of its own receives the datagrams, so the sessions go on while the server waits for a
connection slot for a new peer; that peer's first datagram is lost then, as a network would lose
it. The default listener ignores empty datagrams, and a reply larger than `max_send_size` (8 KiB by default) goes
out as several datagrams.
The listener truncates incoming datagrams to `max_datagram_size` before computing the session
key. On Windows it receives into a buffer of at least 64 KiB to preserve the sender address.

If a receive is interrupted or a peer causes a connection reset or refusal, the listener
keeps existing sessions and retries immediately. Consecutive failures trigger a backoff
of up to 100 ms. A successful receive resets the delay.

```rust
Server::builder(LineFilter::default)
    .on_package(echo)
    .configure(|options| options.idle_session_timeout = Some(Duration::from_secs(60)))
    .listen_udp("0.0.0.0:4040")
```

By default writes may be batched. For protocols that rely on packet boundaries, set
`.preserve_datagram_boundaries(true)` on the `UdpListener`. Each nonempty send then uses
one datagram, including all slices of a single `send_vectored`. A send larger than
`max_send_size` fails without affecting earlier packets. Inbound framing still depends
on the pipeline filter.

Use `.keyed_by(...)` to compute a candidate key synchronously. An optional
`.route_resolver(...)` can await a lookup and return the final routing key, or return
`None` to drop the datagram. Authenticate the peer separately.

Configure the resolver after `keyed_by`. Each source address keeps receive order in a
bounded queue. Extra datagrams are dropped when the queue fills. Different peers can run
concurrently, with up to 64 active lookups and five seconds per lookup by default. Set
`route_resolve_concurrency(1)` for total receive order. A slow lookup then delays all peers.

### KCP

Enable `kcp` for the server and add `client` for `KcpConnector`. The prelude includes
`KcpServerBuilderExt` and, with `udp`, `UdpServerBuilderExt`. These register
`KcpListenerFactory` and `UdpListenerFactory` respectively. TCP and KCP can share a port
number because KCP binds UDP. Give a raw UDP listener a separate UDP port.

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
    .connect("127.0.0.1:4040").await?;
client.send("hello\r\n").await?;
let reply = client.receive().await?;
client.close().await;
server.shutdown().await;
```

- In `Standard` mode the client chooses a fresh conversation ID, or you can set a nonzero
  ID with `KcpConnector::conv`. Connecting opens a local socket. Send first to open a server
  session, and use a response deadline when you need to confirm reachability.
- For .NET SuperSocket.Kcp, use `.handshake(KcpHandshake::SuperSocket)` on both ends, or append
  `-- supersocket` to both example commands. The client retries a 24-byte hello (command
  `0x80`, conversation zero) until the server assigns an ID or the handshake times out.
  Neither mode authenticates the peer or encrypts traffic.
- Use the same application framing on both ends. The send queue batches writes and KCP
  handles segmentation, ordering and retransmission. A completed send does not confirm
  application delivery. Allow time for outstanding ACKs in `close_timeout`.
- The listener limits pending sessions to 64 by default. A busy route can drop a datagram
  before KCP acknowledges it. Active streams keep receiving after `stop_accepting()`.
  A peer silent for three keep-alive intervals expires (90 seconds by default).

### QUIC

Enable `quic` for the server and add `client` for `QuicConnector` and `QuicConnection`. The
prelude includes `QuicServerBuilderExt`, whose `.listen_quic(address, config)` registers a
`QuicListenerFactory` and reports `ListenAddr::Other("quic://...")` from `start()`. Pass a
pre-bound `QuicListener` (`bind`, `from_socket`, `from_std_socket`) to `.listener(...)` when you
need `local_addr()` before startup. QUIC runs over UDP, so it can share a port number with TCP.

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

- Each client-initiated bidirectional QUIC stream becomes a `Session`. As required by QUIC
  (RFC 9000), the server observes a new stream once the client sends its first bytes (or `FIN`)
  on it. Use the same application framing on both ends. `QuicServerConfig` bounds handshake and
  stream admission with `max_concurrent_handshakes` and `max_pending_streams`.
- Pass `QuicConnector::new(config)` directly to `EasyClient::builder(...).transport(...)` to
  open a connection and stream in one step; `.server_name(...)` overrides the TLS server name
  when dialing an IP address and `.local_addr(...)` selects the local UDP bind address. Call
  `connect_connection(target)` for a cloneable `QuicConnection` (which also implements
  `Connector`) so multiple `EasyClient` instances can open multiplexed bidirectional streams
  over one QUIC connection and TLS 1.3 session without head-of-line blocking across streams.
- Every connection is encrypted and authenticated with TLS 1.3 (`quinn`, `rustls` and `ring`).
  Build `QuicServerConfig` with `new(cert, key)`, `from_der`, `with_rustls` or `with_quinn`,
  and enable mutual TLS with `.client_ca(path)` and `.client_auth_optional(bool)`. Build
  `QuicClientConfig` with `new()` (Mozilla roots), `with_root_certificates`, `from_pem_ca`,
  `from_der_ca`, `with_rustls` or `with_quinn`. Both configs tune `handshake_timeout` and, unless
  a pre-built `quinn` config is supplied via `with_quinn`, `alpn_protocols`, `max_idle_timeout`,
  `keep_alive_interval` and `max_concurrent_bidi_streams`. Sessions report
  `session.is_secure() == true`, and `QuicInfoExt`
  (`session.quic_info()` and `connection_info.quic_info()`) exposes `QuicInfo`:
  `connection_id()`, `stream_id()`, `alpn_protocol()`, `server_name()` and
  `peer_certificates()`.
- Shutting down a session or client finishes the QUIC send stream and waits up to
  `close_timeout` for the peer to acknowledge the final bytes before closing; aborted or
  timed-out streams reset the send stream instead of emitting a clean `FIN`. Calling
  `stop_accepting()` stops accepting new QUIC handshakes and stops admitting new streams while
  active stream sessions continue running.

### HTTP

Use `session.respond_stream(&request, response).await?` to obtain a cloneable
`HttpStreamWriter` that respects `HEAD`. Send bytes with `write` or `try_write`, then
call `end()` to close the connection. Dropping the last writer also closes the stream.
Starting the stream stops subsequent HTTP dispatch.

To create an SSE writer before sending headers, call `session.sse_writer(options)` and
later call `start()` or `start_with(response)`. To send a custom head immediately, use
`session.start_sse_with(response, options)`.

With the `http` feature, `HttpFilter` cuts a connection into `HttpRequest`s, body included,
with keep-alive and chunked bodies, like SuperSocket's `SuperSocket.Http`. `respond` answers
with an `HttpResponse` and keeps the connection alive when both sides allow it, and `start_sse`
opens a Server-Sent Events stream with an optional heartbeat, sent only while nothing else is.
A zero interval disables the heartbeat. SSE requires a completed handshake. Starting the stream
stops further HTTP request dispatch while still detecting disconnects. Use serial handling to
avoid pipelined requests starting early. The last `Content-Type` replaces any earlier values.
SSE always uses `text/event-stream`. For an ordinary fixed-length response the encoder uses
the actual body length and the final keep-alive decision, even if you supplied conflicting headers.
Use `keep_alive(false)` to request closure. For `HEAD`, `respond` omits the body.
For `204 No Content`, the encoder omits the body, `Content-Length` and `Transfer-Encoding`,
even if the application supplied them.
Requests whose body framing is ambiguous, such as `Transfer-Encoding` together with
`Content-Length`, are rejected, as RFC 9112 requires. This is a small HTTP for services that
speak it next to their own protocol, such as a health endpoint or a push stream, not a web
framework.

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

### Configuration

With the `config` feature, `ServerOptions::load` reads a TOML or JSON file. Every field has a
default, and environment variables override the file. Values are converted to the type of
their field, so numbers may be written as strings and durations as `"30s"` or a number of
seconds:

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

#### Start and manage servers from a file

With the `config` feature, `Bootstrap::load_default()?` reads [servers.json](servers.json)
from the working directory. Pass a path with `Bootstrap::load("conf/servers.json")?` or
`Bootstrap::load("servers.toml")?`. The [TOML example](servers.toml) and this JSON use the
same registered `echo` factory twice. Each instance has its own port and sessions.

```json
{
  "servers": [
    {
      "name": "first",
      "server_type": "echo",
      "listeners": [{ "address": "127.0.0.1:4040" }]
    },
    {
      "name": "second",
      "server_type": "echo",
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

// Startup hooks have finished. The application can keep working.
if let Some(first) = host.get("first") {
    println!("{} {:?} sessions={}", first.status(), first.addresses(), first.session_count());
}

let signal = shutdown_signal().await;
host.shutdown().await;
signal?;
```

Each entry needs a unique `name` and a registered `server_type`. The other fields are
`ServerOptions`. File options replace the builder's options, including TCP and Unix listeners.
TOML uses the same `servers` array. Set `SUPERSOCKET__SERVERS__0__LISTENERS__0__ADDRESS=127.0.0.1:5050`
to override the first address. All instances are built before any start, then started in file
order. If startup fails, previously started instances shut down before the error returns.

Keep `host` alive while serving. List instances with `host.servers()` or look one up by name
with `host.get(name)`. Both an instance and the whole host support `stop_accepting()` to drain
existing sessions and `shutdown().await` to wait for shutdown. For the echo server above,
`first.as_server::<TextPackage, ()>()` gives you the typed server. Use `server.info().sessions()`
to look up sessions, push messages or close connections. A type mismatch returns `None`.

#### Hot reload and runtime changes

The host checks file contents once a second by default, for both TOML and JSON. It reapplies
the environment overrides captured at startup. Set `.reload_interval(Duration::from_secs(5))`
to change the interval or `.reload_interval(Duration::ZERO)` for manual reloads only.
Edit the `servers` array to add, update or remove instances. Use `servers = []` or `{"servers":[]}`
to stop all instances while continuing to watch the file.

- Reloads match instances by name. Existing connections pick up new runtime settings without
  reconnecting.
  The old instance stops accepting and shuts down after its last connection finishes.
  Reordering entries keeps the same instances.
- Removing a name from the file closes all its connections. Editing a name in the file counts as
  removing the old service and adding a new one. Use `host.update` to rename without disconnecting.
- Old and new connections share the same `max_connections` limit. Lowering it lets existing
  connections continue. Waiting peers are admitted once the count falls below the new limit.
- New listeners accept after all replacements are ready. Startup hooks should avoid waiting
  for a reply from a new listener. Invalid files, unknown types and bind failures leave the
  old servers running. Edit the file or call `host.reload().await?` to retry a rejected update.
- A replacement can take over a fixed TCP address or Unix path. Changing the listener backlog,
  `reuse_port` or TCP socket buffer sizes on that address requires releasing and rebinding it first.
  Replacements using port zero receive a fresh port.

Successful `host.add`, `host.update` and `host.remove` calls save changes to the original JSON or
TOML file before returning. Atomic replacement uses a temporary file in the same
directory and requires write access to both. Startup or save failures leave existing servers in
place. Environment overrides stay out of the file. Saving JSON reformats the document.

Run updates on the original Tokio runtime and use one writer per file. If an external edit is
detected, load the valid file with `host.reload().await?` before retrying. Edits that conflict
with an environment override and removals that shift an override onto another server are
rejected. On `BootstrapError::Busy`, retry when the current update finishes. Both
`host.stop_accepting()` and `host.shutdown().await` stop file watching and prevent further updates.

`host.update` finds the instance by its current name and passes a copy of its effective settings
to the closure. Change multiple options at once, rename it with `config.options.name` or switch
to another registered type with `config.server_type`. The update returns without waiting for
old clients to disconnect. A no-op returns the same handle and skips writing the file.

```rust
let first = host.update("first", |config| {
    config.options.max_connections = Some(200);
    config.options.max_package_length = 8192;
    config.options.idle_session_timeout = Some(std::time::Duration::from_secs(300));
}).await?;
assert_eq!(first.options().max_connections, Some(200));
```

In a handler, call `session.server().current_options()` for a snapshot of the latest committed
settings. Call it again to see later changes. `session.server().options()` returns the original
settings of the instance that accepted the connection.

| Setting | Effect on existing connections |
|---|---|
| `max_package_length`, `receive_buffer_size` | Subsequent reads use the new settings. A package already being decoded can finish under its original limit before a smaller limit takes effect. |
| `package_handling`, `package_handling_timeout` | Newly dispatched packages use the new policy. Running handlers keep their deadlines. Switching to serial waits for concurrent handlers to finish. |
| `idle_session_timeout`, `clear_idle_session_interval` | Enable, adjust or disable idle checks. Idle time still counts from the last send or receive. |
| `send_buffer_limit`, `send_timeout` | Waiting sends and stalled writes observe the new limits. Timeout changes preserve partial writes and the original start time. |
| `close_timeout` | The next shutdown of a session uses the new deadline. |
| Listener address, socket settings, TLS, handshake timeout, registered type | Apply to new connections. Existing connections keep their transport, protocol and handlers. |

An update does not force a disconnect. Exceeding a new package limit or timeout can still close
the connection.

Use `host.get(name)` for the current instance. Its `session_count()` includes all connected
sessions. `first.as_server::<TextPackage, ()>()` accesses only the current instance. Use
`first.draining()` to find older instances still serving clients or running shutdown hooks.
To retire an old protocol or security setting immediately, call `shutdown().await` on each
older instance. Shutting down the current instance or removing the service closes all its
connections. Dispatch those operations to a management task so a session callback never waits
for its own session to close.

You can also add and remove instances at runtime.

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

Run the [console example](crates/supersocket/examples/bootstrap.rs) from the repository root, connect a client to port 4040,
then type `status`, `send "first" hello`, `drain first` and `stop first` in the server console.
Port 4041 still accepts connections. Type `quit` to shut down all instances.
Try `add "third" 127.0.0.1:4042` and `remove third` to save changes, or `reload` to reload immediately.
Enter these commands one at a time to change the first TCP address and package limit, set
and clear a connection limit, and rename the instance.

```text
update "first" address 127.0.0.1:5050
update "first" max_package_length 8192
update "first" max_connections 200
update "first" max_connections none
update "first" name primary
```

`send "primary" hello` reaches clients that connected both before and after the rename.
`drain`, `stop` and `quit` affect running instances only and leave their file entries intact.

```sh
cargo run --example bootstrap --features config
cargo run --example bootstrap --features config -- servers.toml
```

## Performance

In an echo benchmark on a Ryzen 9 9950X running Linux, with server and load generator pinned to
separate cores (4 cores, 8 threads each), supersocket-rs and SuperSocket on .NET 11 RC2 with
runtime async and server GC ran three rounds each on the same machine at the same time, averaged:

| | supersocket-rs | SuperSocket (.NET 11) |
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

The load generator is in [`tools/bench`](tools/bench), with the steps to reproduce the numbers.

A separate [Rust / C# full-pipeline report](tools/bench/results/2026-11-01-macos-arm64/report.md)
covers custom session state, connection middleware, command dispatch and before/after filters,
with raw samples and reproduction scripts. It runs on macOS / Apple M5 Max, so its numbers
must not be compared directly with the Linux echo results above to infer pipeline overhead.

With thousands of busy connections, Tokio's multi-thread runtime lets some requests wait for
milliseconds, so the p99 latency grows far beyond the median. A busy worker takes up to 1,024 ready
I/O events at once, and the tasks they wake overflow its 256-slot local queue into the global
queue, where they wait behind thousands of others while newly woken tasks keep running first. With
the server on 6 cores, the default runtime's p99 was ahead of .NET SuperSocket's at 1,000
connections, about level with it from 1,500 to 3,000 and 10–22% behind it at 5,000 and 10,000, at
1.7 to 2.3 times the throughput. Two remedies make the waits even, each at a price:

- A current-thread runtime and a server on each core, sharing the port through
  `ListenOptions::reuse_port`. Its p99 was 2.2 to 2.8 times lower than .NET's at every connection
  count, but each server only sees its own sessions.
- A runtime built with `max_io_events_per_tick(256)` and `max_io_events_per_busy_tick(61)`
  (Tokio 1.54 or newer). Its p99 was 1.9 to 2.5 times lower than .NET's at every count, at 8–32%
  less throughput than the default.

Do not use `global_queue_interval(1)` for this: its percentiles look better still, but it starved
some connections for seconds.

[`tools/bench`](tools/bench/README.md#tail-latency-with-thousands-of-connections) explains the
cause and the trade-offs and has the measurements and how to reproduce them.

## Roadmap

- A run of the Autobahn test suite

## License

Apache License 2.0. supersocket-rs is an independent implementation that follows the
architecture of [SuperSocket](https://github.com/kerryjiang/SuperSocket) by Kerry Jiang and
contributors; see [NOTICE](NOTICE).
