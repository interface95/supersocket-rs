# supersocket-rs

[English](README.md)

基于 [tokio](https://tokio.rs) 的 Rust 套接字服务器框架，架构参照 .NET 的
[SuperSocket](https://github.com/kerryjiang/SuperSocket)。

你只需要描述字节流怎么切成包、每个包怎么处理；接受连接、缓冲、分包、会话、超时、TLS 和优雅关闭都由
supersocket-rs 负责。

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

> **状态：** 早期开发阶段，还没有发布到 crates.io，API 仍可能调整。需要 Rust 1.85 或更高版本。

## 功能

- **协议过滤器**把字节流切成包：按行、按结束符、定长、带长度字段的定长包头、首尾标记，也可以自己实现。
  过滤器可以在连接中途切换到另一个过滤器。
- **会话**是很轻的句柄，可以克隆到别的任务里随时发送。可以挂带类型的会话状态，也可以通过扩展表挂任意数据。
- **命令**按 key 分发包，命令过滤器在命令执行前后运行；任意类型的包都能映射成带 key 的包再分发，命令正文还可以是 JSON。
- **中间件**能看到会话的建立和关闭，也可以拒绝会话。
- 每个会话的包可以**串行或并发**处理，有处理超时，出错时由错误回调决定会话是否继续。处理函数 panic 会被捕获并交给错误回调，不会拖垮服务。
- **合并发送**：处理一批包期间排队的数据用一次系统调用发出；对方读得慢时 `send` 会等待，也可以设发送超时。
  `send_with` 把回复直接编码进发送缓冲区。
- **空闲会话不占缓冲区**，大量长期空闲的连接也很省内存。
- **客户端**照 SuperSocket 的 `EasyClient` 设计：通过一串连接器建立连接（先 TCP 或 HTTP CONNECT、SOCKS4、SOCKS5 代理，再套 TLS），
  复用服务端的协议过滤器和发送队列。
- **WebSocket**（RFC 6455）服务端和客户端建在同一个核心上：握手过滤器读完升级请求后切换到帧过滤器，握手完成后会话才算连上。
  分片、ping 和关闭握手都替你处理好了，大消息可以分片发送，并和 tungstenite 做过互通测试。
- 通过 rustls 支持 **TLS**，包括客户端证书认证；部署在负载均衡后面时支持 **PROXY protocol** v1 和 v2；
  每个监听地址可以单独设置 TCP keepalive 和 socket 收发缓冲区。
- **任意传输层**：TCP 监听器旁边可以配 Unix 套接字监听器，自己的传输层实现 `Listener` 即可接入；stdin/stdout、
  HTTP 升级后的连接也能交给服务端处理；连接还可以套上**流包装层**，比如内置的 gzip 压缩。会话也可以把连接交还出来，
  让另一个协议接管。
- **UDP**：一个监听器把数据报按发送方分成会话，过滤器、命令和中间件在 UDP 上照常工作。
- **KCP** 在 UDP 上提供可靠有序的字节流，支持标准 KCP 和 SuperSocket.Kcp 的 Hello 握手。
- **QUIC**：基于 `quinn` 和 TLS 1.3（`rustls`）在 UDP 上提供加密的多路复用字节流，每条双向流成为一个会话，多个客户端可以共用同一条连接而不会跨流队头阻塞。
- **HTTP/1.1**：请求过滤器支持 keep-alive 和分块正文，附带响应类型和 Server-Sent Events，适合在自己的协议之外再提供 HTTP 接口。
- **配置**可以从 TOML 或 JSON 文件读取，并用环境变量覆盖；日志用 **tracing**；收到 Ctrl+C 或 SIGTERM 时优雅关闭。

## 开始使用

在第一个版本发布之前，先直接依赖仓库：

```toml
[dependencies]
supersocket = { git = "https://github.com/interface95/supersocket-rs" }  # 可选 feature："tls"、"config"、"client"、"proxy"、"websocket"、"deflate"、"gzip"、"codec"、"command-discovery"、"json"、"udp"、"kcp"、"quic"、"http"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

`crates/supersocket/examples` 里有可以直接运行的示例：

```sh
cargo run --example echo_server        # nc 127.0.0.1 4040
cargo run --example command_server
cargo run --example discovery_server --features command-discovery
cargo run --example session_server    # 自定义会话、命令与中间件配合使用
cargo run --example custom_protocol
cargo run --example live_chat
cargo run --example tls_echo_server --features tls
cargo run --example config_server --features config
cargo run --example bootstrap --features config         # 按名称管理多个服务
cargo run --example echo_client --features client     # 先运行 echo_server
cargo run --example proxy_client --features proxy -- 127.0.0.1:1080 example.com:80
cargo run --example websocket_echo_server --features websocket
cargo run --example websocket_chat --features websocket
cargo run --example websocket_client --features websocket,client   # 先运行 websocket_echo_server
cargo run --example udp_echo_server --features udp     # nc -u 127.0.0.1 4040
cargo run --example kcp_echo_server --features kcp
cargo run --example kcp_echo_client --features kcp,client  # 先运行 kcp_echo_server
cargo run --example quic_echo_server --features quic
cargo run --example quic_echo_client --features quic,client  # 先运行 quic_echo_server
cargo run --example http_server --features http        # curl -N http://127.0.0.1:8080/events
cargo run --example switch_protocol    # 第一行选择 TEXT 或 BINARY
cargo run --example stdio_server       # 在标准输入输出上跑命令
```

## 使用说明

### 协议过滤器

| 过滤器 | 分包方式 | 包类型 |
|---|---|---|
| `LineFilter` | 以 `\r\n` 结尾的行 | `TextPackage` |
| `CommandLineFilter` | `KEY 参数1 参数2\r\n` | `CommandPackage` |
| `TerminatorFilter` | 任意结束符 | 自定义 |
| `FixedSizeFilter` | 固定长度 | 自定义 |
| `FixedHeaderFilter` | 包头里带包体长度 | 自定义 |
| `BeginEndMarkFilter` | 首尾标记 | 自定义 |
| `TransparentFilter` | 不分包 | `Bytes` |

带定长包头的二进制协议，实现 `FixedHeaderProtocol` 即可：

```rust
#[derive(Default)]
struct MessageProtocol;

impl FixedHeaderProtocol for MessageProtocol {
    type Package = Message;
    const HEADER_SIZE: usize = 5; // 操作码、2 字节包体长度、2 字节序号

    fn body_length(&self, header: &[u8]) -> Result<usize, ProtocolError> {
        Ok(u16::from_be_bytes([header[1], header[2]]) as usize)
    }

    fn decode(&mut self, package: Bytes) -> Result<Message, ProtocolError> {
        // 包头加包体的完整数据
    }
}

Server::builder(FixedHeaderFilter::<MessageProtocol>::default)
```

多阶段协议可以实现 `PackagePartsProtocol`，再用 `PackagePartsFilter::new(protocol)` 驱动。
各阶段共享一个尚未完成的包。`PartStep::NeedMore` 保留当前进度，`Next` 交给下一阶段，
`Complete` 产出结果。`max_package_length` 累计各阶段消费的字节，`max_transitions` 限制
连续不读数据的阶段切换。整个包至少要消费一个字节。

其他协议直接实现 `PipelineFilter`。在 `next_filter` 里返回另一个过滤器，连接就会切换过去，协议升级就是这么做的。
[`switch_protocol`](crates/supersocket/examples/switch_protocol.rs) 示例里，连接的第一行决定后面用文本协议还是二进制协议。

内置过滤器的解码函数可以是带状态的闭包，比如带一个文本编码。启用 `codec` feature 后，`CodecFilter` 能把任何
`tokio_util::codec::Decoder`（比如 `LengthDelimitedCodec`）当协议过滤器用。对端结束发送后，适配器反复调用 `decode_eof`，
直到所有尾包都已取出。自定义协议可实现 `PipelineFilter::filter_eof`，默认仍丢弃不完整的包。

需要按连接选择协议时，用 `Server::builder_with_context`。服务端先创建会话状态，再调用过滤器工厂。
工厂可以读取 `ctx.session_id()`、`ctx.connection()` 和 `ctx.state::<S>()`。如果需要返回不同类型的
过滤器，实现 `FilterFactory<P>` 并使用 `Server::builder_with_factory`，所有过滤器产出相同的包类型 `P`。
初始过滤器和 `next_filter` 选出的后续过滤器都会通过 `PipelineFilter::set_context` 收到同一份会话状态。

```rust
Server::builder_with_context(|ctx| {
    let end = if ctx.connection().local_addr().port() == 4040 { "##" } else { "\r\n" };
    TerminatorFilter::new(end, TextPackage::decode)
})
```

### 命令和命令过滤器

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
        .add(Secret.with_filter(RequireLogin)) // 只作用于一个命令的过滤器
        .filter(Timing);                        // 作用于所有命令的过滤器
    commands.on_unknown(async |session, package| {
        session.send(format!("unknown command {}\r\n", package.key)).await?;
        Ok(())
    });
})
```

`CommandFilter` 实现 `on_executing`（返回 `false` 跳过命令）和 `on_executed`（拿到命令的执行结果）。

需要在命令完成后读取本次调用的数据时，用 `commands.filter_with(project, after)`。
`project` 在命令取得包的所有权之前返回 `Some(state)`，`after` 收到同一份状态和执行结果。
返回 `None` 会跳过命令。单个命令可用 `command.with_projected_filter(project, after)`。
需要异步钩子时实现 `CommandContextFilter`，通过 `filter_with_context` 或 `with_context_filter` 安装。

任意类型的包先经过一个映射函数变成带 key 的包，就能分发给命令，对应 SuperSocket `UseCommand` 的 `IPackageMapper`。
开启 `json` feature 后，命令正文可以是 JSON，在命令运行前解码好，对应 `JsonAsyncCommand<T>`：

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

// 形如 `LOGIN {"user": "alice"}` 的行：第一个词是 key，其余是正文。
Server::builder(LineFilter::default).commands_with(
    |line| CommandPackage::decode(Bytes::from(line.text)).map(Some),
    |commands| {
        commands.add(Json(Login));
    },
)
```

### 自动发现命令

开启 `command-discovery`，在上面的 `Add` 和 `Secret` 结构体上分别加上属性，保留原来的
`AsyncCommand` 实现。启动时就可以按组注册命令，无需逐个调用 `add`。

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

`discover()` 只加载未分组的命令。`discover_group("admin")` 只加载该组，分组本身不做鉴权。
可以在同一闭包中用 `add` 注册需要传入依赖的命令。重复的 key 会在配置时触发 panic。
只有编译并链接到程序中的模块才会参与发现，新文件仍需用 `mod` 引入。
如果命令放在单独的 crate 中，启动程序没有直接使用其中的类型，可以用 `use my_commands as _;` 引入该 crate。
见[可运行示例](crates/supersocket/examples/discovery_server.rs)。

默认使用 `CommandPackage` 和会话状态 `()`。用 `#[command(package = MyPacket, state = MyState)]`
指定其他类型，只有两者都匹配才会注册。带字段的命令需要实现 `Default`。
`key = "SUM"` 可覆盖注册时的 key。开启对应 feature 后，`#[command(json)]` 适用于
`JsonCommand`，`#[command(websocket)]` 适用于 `WebSocketCommand`，两者组合适用于
`JsonWebSocketCommand`。

### 会话

`Session` 是很轻的句柄，可以克隆到别的任务里随时调用 `send`，并发发送的数据不会交错。会话状态是一个实现了
`SessionState` 的类型，它的字段可以直接在会话上访问：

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
    .session::<Chatter>() // 要在注册处理函数和命令之前调用
```

`session.server().sessions()` 列出当前所有会话，可以用来广播。`session.extensions()` 按类型存数据，适合中间件使用。
用 `.service(value)` 注册的共享服务，可以通过 `session.server().service::<T>()` 取到。为会话 spawn 的任务可以等待
`session.closed()`，在会话关闭时一起结束。

广播不该等最慢的那个客户端：`try_send` 有空间就入队，没有就返回 `WouldBlock`；`for_each` 遍历会话时不做快照：

```rust
session.server().sessions().for_each(|other| {
    let _ = other.try_send(&line); // 不再读数据的客户端会被跳过
});
```

会话状态可以用 `.session::<S>()` 按 `Default` 创建，也可以用 `.session_with(|connection| S { .. })`
根据连接信息（地址、TLS 客户端证书等）创建。

选择会话状态后，可用 `.session_store(store)` 替换默认的内存存储。自定义 `SessionStore<S>` 提供
同步的插入、移除、按 ID 查询和遍历操作，避免在其中执行阻塞 I/O。框架负责登记、统计和关闭清理。
`sessions().find(...)` 先取得快照，筛选时可以回查其他会话。只做快速遍历且无需回查容器时，可用 `for_each`。
认证完成且会话已连接后，调用 `session.bind_key(device_id)` 绑定业务标识，通过
`server.info().sessions().get_by_key(device_id)` 查询。一个会话只能绑定一个标识，重复绑定时由新会话接管。
旧连接关闭不会清除新绑定，也可以调用 `session.unbind_key()` 主动解绑。

`send_with` 把回复直接编码进发送缓冲区，对应 SuperSocket 里带 `PipeWriter` 回调的 `SendAsync`；`send_fmt!` 在那里直接格式化，
不经过中间的 `String`。`session.status()` 告诉你会话是正在连接、已连接、正在关闭还是已关闭。

```rust
session.send_with(|buf| encoder.encode(&reply, buf)).await?;
send_fmt!(session, "OK {} items\r\n", items.len()).await?;
```

### 包处理、错误和超时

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

默认每个会话的包按顺序一个一个处理。并发模式下，一个会话最多同时有 `max_in_flight` 个包在运行时的工作线程上处理。
会话开始关闭时，`on_error` 可能被跳过，等待错误回包入队的回调也可能被取消。必须执行的清理工作请放在 `Drop` 中。

如果错误回调需要知道出错的请求，使用 `on_error_with_context` 替换 `on_error`。提取器在调度前借用原包。
每次调用有独立的数据，同一会话并发执行同名命令时也不会串用标识。只提取必要字段，避免复制整个包。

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

用 `.package_handling_scheduler(policy)` 安装跨会话共享的 `PackageHandlingScheduler`，例如限制全服
同时执行的处理器数量。调度器通过 `task.session()` 和 `task.package()` 做判断，调用 `task.run().await`
执行一次原处理器。握手包跳过调度器。排队和处理共用 `package_handling_timeout`，会话关闭时取消排队。
并发模式下，进入调度器的顺序可能与收包顺序不同。

`idle_session_timeout` 关掉在这段时间里既没收到也没发出任何数据的会话，所以只往外推数据的会话（比如 Server-Sent Events 流）
不会被当成空闲。`session.last_received_time()` 和 `last_sent_time()` 分别给出两者的时间。
发送空数据或编码器没有追加任何字节时，空闲计时保持不变。

### 接受连接、上限和关闭

```rust
Server::builder(LineFilter::default)
    .on_accept(|connection| !banned(connection.remote_addr().ip())) // 在 TLS 之前，几乎不花代价
    .configure(|options| {
        options.max_connections = Some(10_000); // 限制正在服务的连接数
        options.handshake_timeout = Duration::from_secs(10); // 从开始处理到连上的总时限
    })
```

达到连接上限时，每个监听器最多暂存一个已接受、等待空位的连接，其余连接留在监听队列中。
获得空位后，`handshake_timeout` 覆盖 PROXY protocol 头、TLS 握手、流包装层和协议握手；等待空位不计入这个时限。
绑定监听器和启动中间件期间，`server.status()` 返回 `ServerStatus::Starting`。`serve_connection()` 从启动成功后
才开始接受连接。若启动期间请求停机，`shutdown()` 会等待启动过程回滚。会话开始关闭时，仍在等待的
`on_connected` 回调会被取消，跨 `await` 持有的资源应通过 `Drop` 释放。

滚动重启时，`stop_accepting()` 先关掉监听器，让已有会话继续跑完。排空期间仍可用 `serve_connection()`
交入连接。`run_until(signal)` 让服务端运行到你自己的 future 完成为止。`Server` 实现了 `Clone`，别的任务
可以通过克隆的句柄查询状态和请求关闭。

在会话或中间件里用 `ServerInfo::status()` 读取服务状态。`session.close_reason()` 返回已记录的第一个关闭原因。
停机时 `session.closed().await` 可能先被唤醒，此时查询仍可能返回 `None`。

`on_started` 在监听器启动后按注册顺序执行。`start()` 启动这些回调后返回，`start_async().await` 等待它们执行完毕。
停机会取消未完成的启动回调。连接与中间件结束后，`on_shutdown` 按逆序执行，可用来等待后台任务完成。
所有 `shutdown().await` 调用都会等待清理结束。请在回调内自行限制等待时间，避免递归等待同一服务停机。

### 客户端

开启 `client` feature。`EasyClient` 用协议过滤器把服务端发来的数据切成包，和服务端用的是同一套过滤器：

```rust
let mut client = EasyClient::builder(LineFilter::default)
    .connect("127.0.0.1:4040")
    .await?;
client.send("hello\r\n").await?;
let reply = client.receive().await?; // Some(TextPackage)，连接关闭后返回 None
```

也可以把每个包交给后台运行的处理函数，用返回的发送句柄继续发送和关闭：

```rust
let sender = client.start_receive(async |sender, package| {
    let _ = sender.send(format!("got {}\r\n", package.text)).await;
});
sender.close().await; // 先把队列里的数据发完，最多等 close_timeout
```

如果只需要发起关闭，可调用 `sender.start_close()`，稍后再用 `sender.closed().await` 等待完成。
丢弃最后一个发送句柄也会启动关闭流程。
发送编码器内可以调用 `is_closed()` 和 `start_close()`。当前编码成功后，写入任务会排空这些数据。
编码器执行时持有队列锁，请避免嵌套发送。客户端将 `receive_buffer_size` 设为零时使用默认的 4 KiB。

连接由一串连接器建立，对应 SuperSocket 的 `IConnector`：第一个负责打开连接，后面的依次往外包一层。

用 `.transport(opener)` 替换默认的 TCP 连接器，`.connector(...)` 注册的包装层仍按顺序执行。
同时设置 `.transport(...)` 和 `.proxy(...)` 时，客户端会在拨号前返回 `InvalidInput`。
构建器上的 `local_addr` 和 `no_delay` 只配置默认 TCP。自定义传输的套接字选项由连接器自己管理。

```rust
EasyClient::builder(LineFilter::default)
    .proxy(Socks5Connector::new("127.0.0.1:1080")?.credentials("user", "secret")) // 需要 "proxy" feature
    .tls(TlsConnector::new()) // 需要 "tls" feature，默认用 Mozilla 根证书校验
    .connect("example.com:443")
    .await?;
```

`HttpConnector`（CONNECT 方法）和 `Socks4Connector`（主机名用 SOCKS4a）用法一样；任何实现了 `Connector` 的类型都可以通过
`.connector(...)` 加进来。`ConnectorChain` 把一串连接器变成一个 `Connector`，对应 SuperSocket 里
`ConnectorBase` 通过 `NextConnector` 串起来、由 `BuildConnectors` 组装的链：
`ConnectorChain::new(TcpConnector::new()).then(TlsConnector::new())` 就是 `ProxyConnector` 的
`create_default_connector` 为了连上 HTTPS 代理要返回的东西。

代理连接器的结构和 SuperSocket 的 `SuperSocket.Client.Proxy` 一致。`ProxyConnector` 相当于
`ProxyConnectorBase`：先连上代理（`create_default_connector`，默认是 `TcpConnector`），握手交给
`connect_proxy`。握手在 `ProxyConnection` 上进行：发送请求，用 pipeline filter 切分代理的回复（SOCKS5
每一步通过 `next_filter` 切换过滤器），最后 detach 交出连接，代理在回复之后已经发来的数据也会保留。
其他类型的代理照同样的方式实现 `ProxyConnector` 即可。

`ClientBuilder` 可以留着、也可以克隆，用来重连或者做连接池；协议过滤器每次连接单独创建。

队列接受数据时，底层写入可能尚未完成。使用 `sender.closed().await` 等待结束，再通过
`sender.close_reason()` 区分对端关闭、本地主动关闭和读写错误。`client.typed_sender(encoder)`
将编码器绑定到发送句柄，出站类型可以与入站类型不同。

普通 UDP 客户端只需 `client` 特性。下面的例子保留每个数据报的内容，等待回复时由应用设置超时。
服务端的 `udp` 特性独立启用。

```rust
use supersocket::client::{DatagramFilter, UdpClient};

let mut client = UdpClient::builder(DatagramFilter::default)
    .connect("127.0.0.1:4040").await?;
client.send(b"hello").await?;
let reply = tokio::time::timeout(std::time::Duration::from_secs(2), client.receive()).await??;
```

### WebSocket

启用 `websocket` feature。WebSocket 服务端跑在同一个核心上：第一个协议过滤器读 HTTP 升级请求，读完切换到帧过滤器；
握手完成后会话才算连上，所以广播不会发到还在升级的连接上。监听器配了 TLS 就是 `wss://`。

使用 `listener_factory` 延迟创建监听器。为单条命令指定过滤器时用
`commands.add_filtered(command, filter)`。`extension(factory)` 注册 `WebSocketExtensionFactory`，
由工厂为每次握手协商扩展。同一连接上的扩展不能占用相同的 RSV 位。

如果上游已经完成 HTTP 升级，服务端可通过 `serve_upgraded` 接入连接。把预读的帧字节交给
`WebSocketUpgrade::server().buffered(tail)`，并提供握手中已选定的协议和扩展。
即使没有预读数据，服务端也会立刻触发连接回调。调用方设置的 `transport_key` 会保留。
单独使用帧编解码时，按当前端的角色选择 `server()` 或 `client()`，再调用 `build_codec()`。
外部升级时按协商次序配置 `extension` 和 `compression`。自定义扩展需要整条消息，
使用 `encode_fragmented` 或 `WebSocketStream::send_fragmented` 发送分片。此时
`WebSocketSession::send_fragmented` 的逐块写入返回 `Unsupported`。

`WebSocketBuilder` 也支持连接工厂、会话存储和包调度。它在构建时对最终监听列表执行
`configure_listeners`。调度器只接收完整的文本和二进制消息，可以用 `task.package().message()`
读取内容。握手、控制帧和未组装完的分片由协议层处理。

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
            let _ = other.try_send(&message); // 广播，读得慢的客户端会被跳过
        }
        Ok(())
    })
    .listen("0.0.0.0:4040")
    .build()?
    .run()
    .await
```

请在 `on_connected` 中发送欢迎消息。握手验证期间发送会返回 `NotConnected`。
`session.close(CloseCode::NORMAL, "bye")` 发起关闭握手并唤醒等待 `closed()` 的任务。
服务端关闭时会给每个客户端发 1001（going away）。
`max_package_length` 同时限制单帧大小和分片拼接后的消息大小。`ping_interval` 定时给每个客户端发 ping，
`pong_timeout` 关掉一直没有回应的连接。两者均要求正时长。只设置 `pong_timeout` 时，
默认心跳间隔是其一半。若最终间隔为零或超出时钟范围，`build()` 会返回错误。

```rust
WebSocketServer::builder()
    .ping_interval(Duration::from_secs(30))
    .pong_timeout(Duration::from_secs(90))
```

文本消息可以分发给命令，对应 SuperSocket WebSocket 的 `UseCommand`：消息的第一个词是 key，其余是参数。
子协议可以有自己的处理器，对应 `UseWebSocketMessageHandler(protocol, ..)`；客户端也提供的第一个子协议会被选中：

```rust
WebSocketServer::builder()
    .commands(|commands| {
        commands.add(Add); // 一个 `WebSocketCommand<CommandPackage>`："ADD 1 2" 回 "3"
        commands.add(Json(Join)); // "json" feature：`JsonWebSocketCommand`，处理 "JOIN {\"room\": \"lobby\"}"
    })
    .subprotocol("chat", |chat| chat.on_message(broadcast))
    .subprotocol("calc", |calc| calc.commands(|commands| { commands.add(Add); }))
```

放不进内存或者边产生边发的大消息可以分片发送。其他消息会等它发完；ping、pong 和关闭帧不用等：

```rust
let mut message = session.send_fragmented(MessageKind::Binary).await?;
for chunk in chunks {
    message.write(&chunk).await?;
}
message.finish(b"").await?;
```

启用 `deflate` feature 后，`compression(CompressionOptions::default())` 向客户端提供逐消息压缩（RFC 7692
`permessage-deflate`），浏览器和多数库都接受。默认两边都不在消息之间保留压缩窗口，所以空闲连接不占压缩状态，
压缩器从池子里取、压完归还。短于 `threshold`（1 KiB）的消息和压了也不会变小的消息按原样发送；
`max_package_length` 对解压后的消息同样生效。

再启用 `client` feature，就可以用 `WebSocketClient`。它和 `EasyClient` 用同一套连接器，所以代理和 `wss://` 的用法也一样：

```rust
let mut client = WebSocketClient::connect("wss://example.com/chat").await?;
client.send_text("hello").await?;
let reply = client.receive().await?; // Some(Message)，连接关闭后返回 None
client.close(CloseCode::NORMAL, "done").await?;
```

WebSocket 服务端用到的两个核心功能，别的协议也能用：一是 `PackageHandler` 类型，它的 `closing` 钩子可以在关闭前排一条告别消息；
二是 `ServerBuilder::require_handshake`，在处理器调用 `session.complete_handshake()` 之前，会话不进会话容器，连接回调也先不触发。

### 中间件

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

会话是并发建立的，所以限流时要自己计数，不能依赖 `session_count()`。

### 自定义会话、命令与中间件的完整示例

[`session_server.rs`](crates/supersocket/examples/session_server.rs) 使用组合和 trait，把这些扩展点放在同一个可运行的服务中，无需额外 feature：

| 组件 | 职责 |
|---|---|
| `UserState` / `Session<UserState>` | 每个连接独立保存昵称，通过 `SessionState` 发送欢迎消息、记录关闭事件 |
| `ConnectionLimit` | 会话中间件，最多放行两个连接；拒绝多余连接，并在已放行连接关闭时释放名额 |
| `Name`、`WhoAmI`、`Echo`、`Quit` | 实现 `AsyncCommand`，分别设置昵称、查询状态、回显消息、关闭会话 |
| `RequireName` | 单命令过滤器，只允许设置了昵称的会话执行 `ECHO`；拒绝命令后连接仍然可用 |
| `Audit` | 全局命令过滤器，记录已匹配命令的分发前后日志，包括被单命令过滤器跳过的命令 |

启动服务：

```sh
cargo run --example session_server
```

在另一个终端发送命令，`printf` 会加上协议要求的 CRLF：

```sh
printf 'ECHO hello\r\nNAME alice\r\nWHOAMI\r\nECHO hello\r\nQUIT\r\n' | nc 127.0.0.1 4040
```

预期响应：

```text
READY commands: NAME <name>, WHOAMI, ECHO <text>, QUIT
ERR set NAME first
OK name=alice
OK name=alice
OK echo=hello
BYE
```

命令名使用大写；昵称允许 1–32 个 ASCII 字母、数字或下划线。`NAME` 只是设置当前连接的演示昵称，不做身份认证。
未设置昵称时，`WHOAMI` 返回 `OK name=anonymous`；未知命令返回 `ERR unknown command`。`QUIT` 发完告别消息后关闭连接。

在三个终端分别执行 `nc 127.0.0.1 4040` 并保持连接，第三个会收到 `ERR server busy` 后断开。关闭任一已放行连接后，新连接又能进入。
服务端日志可观察中间件准入、会话连接、命令过滤、名额释放和会话关闭；Ctrl+C 会优雅关闭整个服务。
需要换端口时运行 `cargo run --example session_server -- 127.0.0.1:4041`，客户端使用相同端口。

### TLS

开启 `tls` feature，给监听地址配上 PEM 格式的证书链和私钥：

```rust
.configure(|options| {
    options.listeners.push(ListenOptions {
        tls: Some(TlsOptions::new("cert.pem", "key.pem")),
        ..ListenOptions::new("0.0.0.0:4443")
    });
})
```

TLS 握手在每个连接自己的任务里进行，慢客户端不会拖住接受新连接；它和建立连接的其他步骤一起受 `handshake_timeout` 限制。

要求客户端出示证书时，配上签发客户端证书的 CA；会话里可以拿到客户端发来的证书：

```rust
let tls = TlsOptions {
    client_ca: Some("clients.pem".into()),
    client_auth_optional: false, // 设为 true 时，没有证书的客户端也接受
    ..TlsOptions::new("cert.pem", "key.pem")
};
// 处理函数里：session.tls_info().unwrap().peer_certificates()
```

其他需求，比如 ALPN、按域名用不同证书，可以用 `TlsOptions::with_config(Arc::new(server_config))`
直接传入完整的 rustls 配置。

### 部署在代理后面

放在 HAProxy、nginx 或 AWS Network Load Balancer 后面、并且代理会发 PROXY protocol 头时，给监听地址打开这个选项。
这样 `session.remote_addr()` 就是客户端的地址而不是代理的地址，中间件一开始就能看到；头里的其他内容在
`session.proxy_info()` 里。没有合法头的连接会被直接关闭，所以只在只能经由代理访问的监听地址上打开。

```rust
ListenOptions {
    proxy_protocol: true,                        // 支持 v1 和 v2；同时开 TLS 时先读头再握手
    keepalive: Some(Duration::from_secs(60)),    // TCP keepalive
    socket_receive_buffer_size: Some(256 * 1024), // SO_RCVBUF；发送缓冲区用 socket_send_buffer_size
    ..ListenOptions::new("0.0.0.0:4040")
}
```

`reuse_port: true` 会在绑定前设置 `SO_REUSEPORT`，这样多个服务端（比如每个单线程运行时各一个）可以监听同一个地址，
由 Linux 把新连接分给它们。这个选项在 Solaris、illumos、Cygwin 和 NuttX 以外的 Unix 系统上生效，
在其他系统上以及对 Unix 域套接字监听器都会被忽略。由于设置了它的套接字都能绑定这个端口，误启动的第二个服务端副本
也会绑定成功，而不是以 `AddrInUse` 失败，内核还可能把新连接分给它。
其他 socket 选项可以用 `ServerBuilder::configure_socket(|stream| ...)`，每个新连接都会调用。

### 其他传输层和流包装层

监听器不止 TCP。监听器可以是 Unix 域套接字，在 builder 或配置文件里都能配；任何传输层实现 `Listener` 就能成为监听器，
对应 SuperSocket 的 `IConnectionListener`：它接入的连接和其他连接一样受连接上限和握手超时约束，`stop_accepting()`
也会停掉它。`start()` 以 `ListenAddr` 的形式报告每个监听器的位置。之前运行留下的 Unix socket 文件会被替换；
还有别的进程在服务的则不会，`start()` 以 `AddrInUse` 失败。监听器关闭时文件会被删掉。

```rust
Server::builder(LineFilter::default)
    .listen("0.0.0.0:4040")
    .listen_unix("/tmp/app.sock") // 配置文件里写 `path = "/tmp/app.sock"`
    .listener(my_listener)        // 任何实现了 `Listener` 的类型
```

使用 `.listener_factory(factory)` 可以推迟到 `start()` 时再绑定端口。工厂可以实现 `ListenerFactory`，
也可以是返回 `io::Result<L>` 的闭包。每次启动都会重新创建监听器。启动失败会释放本次创建的监听器，
并保留通过 `.listener(...)` 传入的已绑定实例供下次重试。返回的地址列表先列出内置的 TCP 和 Unix 端点，
随后按注册顺序列出自定义监听器。

`listener_factory_with(bind, configure)` 会在每次启动时把最终的 `&ServerOptions` 交给 `bind`。
通过 `configure` 为这个自定义监听器增加专属的 `ListenerSetup`。局部流包装层接在全局层之后，
局部连接工厂只覆盖这个监听器使用的工厂。

连接也可以一个一个交给运行中的服务端，比如用 `tokio::io::join` 拼起来的 stdin/stdout（见
[`stdio_server`](crates/supersocket/examples/stdio_server.rs) 示例），或者 HTTP 服务端升级后的连接。
它会和其他会话一样：经过中间件、进入会话容器、随服务端关闭而关闭。服务端也可以完全不配置监听地址。

```rust
server.serve_connection(stream, ConnectionInfo::default())?; // 管道没有 IP 地址
```

会话可以用 `session.detach()` 交还连接，对应 SuperSocket 的 `DetachAsync`。调用成功后，新的发送和仍在等待队列空位的
发送都会返回 `BrokenPipe`。写任务先发完已经接收的数据，会话以 `CloseReason::Detached` 关闭。
交接发生在处理函数返回之后，请在另一个任务中等待返回的 future。它会给出原始连接和提前读到的字节，交接失败时返回 `None`。
如果必须从当前包结束处切换协议，请使用串行处理或将 `max_in_flight` 设为 1。更高的并发上限允许
框架提前分派后续包，交接时只能保留尚未消费的字节。

```rust
let detaching = session.detach()?;
tokio::spawn(async move {
    if let Some(connection) = detaching.await {
        websocket_server.serve_connection(connection.into_stream(), ConnectionInfo::default())?;
    }
});
```

流包装层在 TLS 握手之后包住每个连接，对应 SuperSocket 的 `IConnectionStreamInitializer`。启用 `gzip` feature 后，
`GzipLayer` 对连接双向压缩，客户端用 `GzipConnector` 配合：

```rust
Server::builder(LineFilter::default).stream_layer(GzipLayer)
EasyClient::builder(LineFilter::default).connector(GzipConnector)
```

自己的包装层（比如流量统计、其他加密）实现 `StreamLayer` 即可。

用 `.listen_with` 给单个端口添加包装层，或用 `.configure_listeners` 按现有 TCP 和 Unix 监听配置
选择处理方式。TLS 握手后先运行全局层，再运行监听器自己的层，最后由 `ConnectionFactory` 创建读写两端。
监听器自己的工厂优先于全局工厂，整个过程共用握手超时。全局工厂也适用于自定义监听器和 `serve_connection`。

```rust
Server::builder(LineFilter::default)
    .listen_with("127.0.0.1:4040", |setup| setup.stream_layer(GzipLayer))
    .listen("127.0.0.1:4041")
```

### UDP

开启 `udp` feature 后，`UdpListener` 把数据报当作会话来服务，对应 SuperSocket 的 `UseUdp()`：一个对端的第一个数据报打开一个会话，
之后同一对端的数据报都交给它，会话发出的数据以数据报形式回到对端。哪些数据报属于同一个会话由 `SessionKey` 决定，默认按对端地址，
对应 SuperSocket 的 `IUdpSessionIdentifierProvider`。UDP 上对端不会说再见，所以要设置 `idle_session_timeout` 关掉沉默的会话。

在 `.keyed_by(...)` 后调用 `.expose_key()`，工厂就能通过 `ConnectionInfo::transport_key::<T>()`
读取类型为 `T` 的路由键。路由键可能来自对端，只有业务认证通过后才能用它绑定会话。

数据报由一个单独的任务接收，所以服务端为新对端等待连接名额时，已有会话照常收发；那个新对端的第一个数据报这时会丢掉，
就像网络丢包一样。默认忽略空数据报，超过 `max_send_size`（默认 8 KiB）的回复会拆成多个数据报发出。
监听器先按 `max_datagram_size` 截断收到的数据报，再计算会话键。Windows 上的接收缓冲区至少为 64 KiB，以便保留发送方地址。

收包被中断，或收到对端重置、拒绝连接等错误时，监听器会保留已有会话并立即重试。连续失败时会逐步延长重试间隔，
最长 100 ms。成功收包后，重试间隔重置。

```rust
Server::builder(LineFilter::default)
    .on_package(echo)
    .configure(|options| options.idle_session_timeout = Some(Duration::from_secs(60)))
    .listen_udp("0.0.0.0:4040")
```

默认写入会合并多次发送，接收方应按业务协议分帧。需要每次发送独立成为一个数据报时，
在 `UdpListener` 上设置 `.preserve_datagram_boundaries(true)`。每次非空发送只写一个报文，
`send_vectored` 的多个切片仍组成一个报文。超过 `max_send_size` 时发送失败，之前的报文不受影响。
此设置只管出站写入，入站数据仍由协议过滤器处理。

`.keyed_by(...)` 可以同步提取候选键。需要等待会话索引时，使用 `.route_resolver(...)` 返回最终路由键，
返回 `None` 可以丢弃数据报。路由键不代表已经完成身份认证。

在 `keyed_by` 之后安装解析器。同一来源地址的查询按接收顺序执行，队列满时会丢弃后续报文。
不同来源可以并发查询，默认最多 64 个，单次等待上限为 5 秒。如需全局按接收顺序处理，
可设置 `route_resolve_concurrency(1)`，此时慢查询也会推迟其他对端的查询。

### KCP

服务端开启 `kcp`，客户端再开启 `client` 即可使用 `KcpConnector`。`prelude` 按功能开关导出
`KcpServerBuilderExt` 和 `UdpServerBuilderExt`，分别注册 `KcpListenerFactory` 与 `UdpListenerFactory`。
KCP 使用 UDP，可以与 TCP 使用相同的端口号。普通 UDP 监听器需要另选一个 UDP 端口。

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

- 默认的 `Standard` 模式由客户端生成会话标识，也可通过 `KcpConnector::conv` 指定非零值。
  `connect()` 成功只表示本地套接字已就绪。客户端先发数据，服务端才会创建会话。需要确认对端在线时，请为响应设置超时。
- 与 .NET SuperSocket.Kcp 对接时，双方选择 `.handshake(KcpHandshake::SuperSocket)`，或在两个示例命令后都追加
  `-- supersocket`。客户端重复发送 24 字节的 Hello（命令字 `0x80`，会话标识为零），直到收到服务端分配的标识或握手超时。
  两种模式均不提供身份认证和加密。
- 两端需要使用一致的业务分帧规则。发送队列会合并写入，KCP 负责分段、排序和重传。发送成功不代表对端业务已处理。
  关闭时请用 `close_timeout` 为未确认的数据留出时间。
- 监听器默认最多缓存 64 个待接入会话。单个会话繁忙时，接收任务可在 KCP 确认前丢弃数据报。
  `stop_accepting()` 后已有会话继续收发。连续三个保活周期没有收到对端数据时会断开，默认共 90 秒。

### QUIC

服务端开启 `quic`，客户端再开启 `client` 即可使用 `QuicConnector` 和 `QuicConnection`。`prelude` 导出
`QuicServerBuilderExt`，通过 `.listen_quic(address, config)` 注册 `QuicListenerFactory`，`start()` 会报告
`ListenAddr::Other("quic://...")`。需要在启动前读取 `local_addr()` 时，可把预先绑定的 `QuicListener`（`bind`、
`from_socket`、`from_std_socket`）传给 `.listener(...)`。QUIC 使用 UDP，可以与 TCP 共用同一个端口号。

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

let client_config = QuicClientConfig::new().alpn_protocols(["echo"]); // 默认用 Mozilla 根证书校验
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

- 客户端发起的每条 QUIC 双向流都会成为一个 `Session`。按 QUIC（RFC 9000）规范，客户端在流上发出首批字节（或 `FIN`）后，
  服务端才会感知到这条新流。两端需要使用一致的业务分帧规则。`QuicServerConfig` 通过
  `max_concurrent_handshakes` 和 `max_pending_streams` 限制握手与待接入流的队列上限。
- 把 `QuicConnector::new(config)` 直接传给 `EasyClient::builder(...).transport(...)` 可一步建立连接并打开双向流；
  按 IP 地址拨号时用 `.server_name(...)` 指定校验用的 TLS 域名，用 `.local_addr(...)` 选择本地绑定的 UDP 地址。
  调用 `connect_connection(target)` 则返回可克隆的 `QuicConnection`（同样实现了 `Connector`），让多个 `EasyClient`
  实例在同一条 QUIC 连接和 TLS 1.3 会话上多路复用各自的双向流，避免跨流的队头阻塞。
- 所有连接均通过 TLS 1.3（`quinn`、`rustls` 与 `ring`）加密和认证。`QuicServerConfig` 可由 `new(cert, key)`、
  `from_der`、`with_rustls` 或 `with_quinn` 创建，并用 `.client_ca(path)` 和 `.client_auth_optional(bool)` 配置双向 TLS。
  `QuicClientConfig` 支持 `new()`（Mozilla 根证书）、`with_root_certificates`、`from_pem_ca`、`from_der_ca`、
  `with_rustls` 和 `with_quinn`。两端配置均可调整 `handshake_timeout`，在未使用 `with_quinn` 直接传入
  `quinn` 配置时还可设置 `alpn_protocols`、`max_idle_timeout`、`keep_alive_interval` 和
  `max_concurrent_bidi_streams`。会话的 `session.is_secure()` 返回 `true`，通过 `QuicInfoExt`
  （`session.quic_info()` 与 `connection_info.quic_info()`）可读取 `QuicInfo` 的 `connection_id()`、`stream_id()`、
  `alpn_protocol()`、`server_name()` 和 `peer_certificates()`。
- 关闭会话或客户端时会结束 QUIC 发送流，并在关闭前最多等待 `close_timeout` 让对端确认最后的数据；中途异常终止或超时的流会发送
  重置帧而非正常结束标志。调用 `stop_accepting()` 后不再接受新的 QUIC 握手，也不再放行新流，已建立的流会话继续运行。

### HTTP

需要连续写入任意字节时，用 `session.respond_stream(&request, response).await?` 获取
`HttpStreamWriter`。它根据请求处理 `HEAD`，也可以克隆给后台任务。用 `write` 或 `try_write`
发送数据，完成后调用 `end()` 关闭连接。最后一个写入器释放时也会关闭流。开始流式响应后，该连接停止分发后续请求。

需要在发送响应头之前准备 SSE 写入器时，先调用 `session.sse_writer(options)`，再用
`start()` 或 `start_with(response)` 启动。直接指定初始响应头可用 `session.start_sse_with(response, options)`。

开启 `http` feature 后，`HttpFilter` 把连接切成一个个 `HttpRequest`（含正文），支持 keep-alive 和分块正文，对应 SuperSocket 的
`SuperSocket.Http`。`respond` 用 `HttpResponse` 应答，双方都允许时保持连接；`start_sse` 打开一条 Server-Sent Events 流，
可以带心跳，心跳只在没有其他数据发出时才发。间隔为零时禁用心跳。
握手完成后才能启动 SSE。启动后该连接只发送事件并监测断开，后续 HTTP 请求不再分发。
请使用默认的串行处理，避免其他请求提前进入处理器。重复设置 `Content-Type` 时仅保留最后一个值，
SSE 始终使用 `text/event-stream`。普通定长响应使用正文的实际字节数和最终的连接复用决定，
即使手填的响应头与之冲突也一样。要关闭连接请用 `keep_alive(false)`。对于 `HEAD` 请求，`respond` 会省略正文。
编码 `204 No Content` 响应时，即使应用显式设置了正文、
`Content-Length` 或 `Transfer-Encoding`，编码器也会省略它们。正文定界有歧义的请求（比如同时带 `Transfer-Encoding` 和 `Content-Length`）
按 RFC 9112 的要求拒绝。这是给在自己协议之外还要提供健康检查、推送流之类接口的服务用的小型 HTTP，不是 Web 框架。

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

### 配置

开启 `config` feature 后，`ServerOptions::load` 可以读取 TOML 或 JSON 文件。每个字段都有默认值，环境变量可以覆盖文件里的值。值会按字段类型转换，数字可以写成字符串，时长可以写 `"30s"` 或秒数：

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

#### 从配置启动并管理服务

启用 `config` 后，用 `Bootstrap::load_default()?` 读取当前工作目录的 [servers.json](servers.json)。
也可以用 `Bootstrap::load("conf/servers.json")?` 或 `Bootstrap::load("servers.toml")?` 指定路径。
下面的 JSON 和 [TOML 示例](servers.toml) 都让两个实例复用程序注册的 `echo` 工厂，各自有独立的端口和会话。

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

// 启动回调已执行完毕，主程序可以继续做其他工作。
if let Some(first) = host.get("first") {
    println!("{} {:?} sessions={}", first.status(), first.addresses(), first.session_count());
}

let signal = shutdown_signal().await;
host.shutdown().await;
signal?;
```

每项都要有唯一的 `name` 和已注册的 `server_type`，其余字段沿用 `ServerOptions`。
文件中的选项会替换构建器上的选项，包括 TCP 和 Unix 监听地址。TOML 使用同样的 `servers` 数组。
可以用 `SUPERSOCKET__SERVERS__0__LISTENERS__0__ADDRESS=127.0.0.1:5050` 覆盖第一个地址。
所有实例先构建，再按配置顺序启动。如果启动失败，已启动的实例会在返回错误前关闭。

服务运行期间请保留 `host`。用 `host.servers()` 枚举实例，或用 `host.get(name)` 按名称查询。
单个实例和整个 `host` 都支持 `stop_accepting()`（保留现有会话）和 `shutdown().await`（等待关闭完成）。
对上面的回显服务，`first.as_server::<TextPackage, ()>()` 返回原类型的服务引用，
可以通过 `server.info().sessions()` 查找会话、主动发送消息或关闭连接。类型不匹配时返回 `None`。

#### 热重载与动态增删改

默认每秒检查一次文件内容，TOML 和 JSON 都支持热重载。启动时捕获的环境变量覆盖会在每次读取时重新应用。
用 `.reload_interval(Duration::from_secs(5))` 调整间隔，或用 `.reload_interval(Duration::ZERO)`
只保留手动重载。编辑 `servers` 数组即可增加、修改或删除实例，用 `servers = []` 或 `{"servers":[]}` 关闭全部实例并继续监听配置。

- 文件重载按名称匹配实例。修改同名服务后，已有连接会使用新的运行时设置，无需重连。
  旧实例停止接收新连接，最后一条连接结束后自动关闭。仅调整顺序不会替换实例。
- 在文件里删除服务会关闭它的所有连接。直接修改文件中的名称会被视为删除旧服务并新增服务。
  需要保留连接时，请用 `host.update` 重命名。
- 新旧连接共用 `max_connections` 额度。调低上限不会踢掉已有客户端。连接数降到新上限以下后，
  等待名额的连接才会开始处理。
- 新服务全部就绪后才接收连接。启动回调应避免等待新监听端口响应。文件无效、类型未注册或端口被占用时，
  保持原服务运行。修正文件即可恢复，也可调用 `host.reload().await?` 重试同一份配置。
- 固定 TCP 地址和 Unix 路径可以移交给新实例。调整同一监听地址的 `backlog`、`reuse_port` 或 TCP 套接字缓冲区大小需要先释放再绑定。
  端口写为 `0` 时，替换实例会重新分配端口。

`host.add`、`host.update` 和 `host.remove` 成功返回时，已按原格式将变更保存到启动时读取的文件，重启后仍然生效。
写入时在同目录准备临时文件并原子替换，需有文件和目录写权限。启动或保存失败时，保留原有服务。
运行时的环境变量覆盖值不会写回。JSON 保存时会重新排版。

请在原 Tokio 运行时操作。同一份文件应由一个进程写入。若检测到外部修改，先用 `host.reload().await?` 加载有效配置再试。
若修改与环境变量覆盖冲突，或删除导致按索引设置的环境变量改变其他服务，操作会被拒绝。并发修改返回 `BootstrapError::Busy` 时，
请在本次更新完成后重试。`host.stop_accepting()` 和 `host.shutdown().await` 都会停止监听文件并禁止后续更新。

`host.update` 按当前名称查找实例，把生效配置的副本交给闭包。可在一次调用中修改多个选项，也可通过
`config.options.name` 重命名，或通过 `config.server_type` 切换到另一个已注册的类型。
更新不会等待旧连接断开。配置不变时，直接返回原句柄并跳过文件写入。

```rust
let first = host.update("first", |config| {
    config.options.max_connections = Some(200);
    config.options.max_package_length = 8192;
    config.options.idle_session_timeout = Some(std::time::Duration::from_secs(300));
}).await?;
assert_eq!(first.options().max_connections, Some(200));
```

在会话回调里调用 `session.server().current_options()` 可取得最近一次成功生效的配置快照。
需要新值时再次调用。`session.server().options()` 仍返回创建该实例时的配置。

| 设置 | 对已有连接的影响 |
|---|---|
| `max_package_length`、`receive_buffer_size` | 新的读取设置用于后续读取。调小包长上限时，已开始解码的包可以按原上限完成，从下一个包开始使用新上限。 |
| `package_handling`、`package_handling_timeout` | 新分发的包使用新策略。已开始的处理任务保留原期限。切换为串行时先等并发任务结束。 |
| `idle_session_timeout`、`clear_idle_session_interval` | 可以在线启用、调整或取消空闲检查，空闲时长仍从最后一次收发计算。 |
| `send_buffer_limit`、`send_timeout` | 排队发送和正在等待的写入也使用新限制。修改超时不会重发已写出的数据或重新开始计时。 |
| `close_timeout` | 下次开始关闭会话时使用新期限。 |
| 监听地址、套接字设置、TLS、握手超时、服务类型 | 只影响新连接。已有连接保留原来的传输、协议和处理函数。 |

更新本身不会强制断线。如果客户端超过新包长上限或触发新超时，服务会按新规则处理并可能关闭该连接。

用 `host.get(name)` 取得当前实例。`first.session_count()` 统计新旧实例的所有在线会话。
`first.as_server::<TextPackage, ()>()` 只访问当前实例，`first.draining()` 可列出仍在处理旧连接或执行关闭回调的实例。
如果需要立即停用旧协议或旧安全设置，可以逐个调用旧实例的 `shutdown().await`。
对当前实例调用 `shutdown().await` 或删除该服务会关闭它的新旧连接。请在独立管理任务中执行这些操作，
避免会话回调等待自身退出。

也可以在运行时添加和删除实例。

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

在仓库根目录运行[控制台示例](crates/supersocket/examples/bootstrap.rs)，在客户端连上 4040 后，依次在服务端输入
`status`、`send "first" hello`、`drain first`、`stop first`。此时 4041 仍可连接。输入 `quit` 关闭全部实例。
用 `add "third" 127.0.0.1:4042` 和 `remove third` 增删并保存服务，用 `reload` 立即重载。
下面的命令可逐行输入，依次修改第一个 TCP 监听地址、包长上限、连接上限，再取消连接上限并重命名。

```text
update "first" address 127.0.0.1:5050
update "first" max_package_length 8192
update "first" max_connections 200
update "first" max_connections none
update "first" name primary
```

`send "primary" hello` 会同时推送给改名前后连接的客户端。
`drain`、`stop` 和 `quit` 只影响运行状态，不会删除文件中的配置。

```sh
cargo run --example bootstrap --features config
cargo run --example bootstrap --features config -- servers.toml
```

## 性能

在 Linux 下的 Ryzen 9 9950X 上做回显压测，服务端和压测客户端各绑 4 个物理核（8 个线程），supersocket-rs
和 .NET 11 RC2 上开了 runtime async 与服务器 GC 的 SuperSocket 同机、同时段各跑 3 轮，平均如下：

| | supersocket-rs | SuperSocket（.NET 11） |
|---|---|---|
| 1 个连接，一问一答 | 21.7 万/秒，p99 5 µs | 11.4 万/秒，p99 49 µs |
| 100 连接，一问一答 | 194 万/秒，p99 92 µs | 153 万/秒，p99 187 µs |
| 1000 连接 | 257 万/秒，p99 0.76 ms | 153 万/秒，p99 1.26 ms |
| 每个连接连发 16 个请求 | 1310 万/秒 | 1060 万/秒 |
| 每 CPU 秒处理的请求数（100 连接） | 30.6 万 | 20.6 万 |
| 压测期间的内存 | 24–30 MB | 112–264 MB |
| 1 万个空闲连接的内存 | 31 MB | 185 MB |

空闲会话不保留读写缓冲区，所以每个空闲连接只占约 2.8 KB。回显只衡量框架本身的开销，实际应用的大部分时间花在别处。

压测工具在 [`tools/bench`](tools/bench)，里面有复现这些数字的步骤。

自定义 Session、连接中间件、命令分发和前后过滤器的完整链路也有
[Rust / C# 对比报告](tools/bench/results/2026-11-01-macos-arm64/report.md)，附原始逐轮数据和复现脚本。
该测试在 macOS / Apple M5 Max 上运行，与上面的 Linux 回显测试环境不同，不能直接计算两者的性能开销差。

连接数上千且都很忙时，Tokio 多线程运行时会让一部分请求等上几毫秒，p99 延迟因此远高于中位数。
忙碌的 worker 一次最多取 1024 个就绪的 I/O 事件，被唤醒的任务会挤满它只有 256 个位置的本地队列，溢出到全局队列，
在那里排在几千个任务后面，而新唤醒的任务一直先运行。服务端用 6 个核时，默认运行时的 p99 在 1000 连接下好于
.NET SuperSocket，1500 到 3000 连接时与它大致持平，5000 和 10000 连接时比它差 10–22%，吞吐是它的 1.7 到 2.3 倍。
有两种办法能让等待变均匀，各有代价：

- 在每个核心上各跑一个单线程运行时和一个服务端，通过 `ListenOptions::reuse_port` 共用端口。各连接数下它的 p99
  都是 .NET 的 1/2.2 到 1/2.8，但每个服务端只能看到自己的会话。
- 用 `max_io_events_per_tick(256)` 和 `max_io_events_per_busy_tick(61)` 构建运行时（需要 Tokio 1.54 或更高版本）。
  各连接数下它的 p99 都是 .NET 的 1/1.9 到 1/2.5，吞吐比默认低 8–32%。

不要为此使用 `global_queue_interval(1)`：它的分位数看起来更好，但会让一部分连接饿上好几秒。

原因、取舍、测量结果和复现方法见 [`tools/bench`](tools/bench/README.md#tail-latency-with-thousands-of-connections)。

## 路线图

- 跑一遍 Autobahn 测试套件

## 许可证

Apache License 2.0。supersocket-rs 是参照 Kerry Jiang 等人的 [SuperSocket](https://github.com/kerryjiang/SuperSocket)
架构独立实现的项目，详见 [NOTICE](NOTICE)。
