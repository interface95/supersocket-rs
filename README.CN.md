# supersocket-rs

[English](README.md) | [更新日志](CHANGELOG.md)

基于 [tokio](https://tokio.rs) 的 Rust 套接字服务器框架，架构参照 .NET 的
[SuperSocket](https://github.com/kerryjiang/SuperSocket)。

你只需要描述字节流怎么切成包、每个包怎么处理；接受连接、缓冲、分包、会话、超时、TLS 与优雅关闭都由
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

> **状态：** 预览阶段，预览版已发布到 crates.io，各预览版之间 API 仍可能调整。需要 Rust 1.85 及以上版本（edition 2024），工作区在 `[workspace.lints.rust]` 中启用 `unsafe_code = "forbid"`。

## 目录

- [功能特性](#功能特性)
- [快速开始](#快速开始)
  - [安装依赖](#安装依赖)
  - [Feature 开关](#feature-开关)
  - [运行示例](#运行示例)
- [架构与工作区](#架构与工作区)
  - [连接生命周期](#连接生命周期)
  - [工作区 Crate 一览](#工作区-crate-一览)
- [核心服务端指南](#核心服务端指南)
  - [协议过滤器](#协议过滤器)
  - [会话](#会话)
  - [命令与过滤器](#命令与过滤器)
  - [中间件](#中间件)
  - [综合示例：自定义会话、命令与中间件](#综合示例自定义会话命令与中间件)
  - [包处理、错误、超时与调度](#包处理错误超时与调度)
  - [服务生命周期、限流与停机](#服务生命周期限流与停机)
- [传输层、安全与流包装层](#传输层安全与流包装层)
  - [TLS](#tls)
  - [PROXY Protocol 与 TCP 套接字调优](#proxy-protocol-与-tcp-套接字调优)
  - [Unix 套接字、自定义监听器与流包装层](#unix-套接字自定义监听器与流包装层)
  - [UDP](#udp)
  - [KCP](#kcp)
  - [QUIC](#quic)
- [应用层协议](#应用层协议)
  - [WebSocket](#websocket)
  - [HTTP/1.1 与 Server-Sent Events](#http11-与-server-sent-events)
- [客户端](#客户端)
  - [EasyClient](#easyclient)
  - [连接器链、代理与自定义传输层](#连接器链代理与自定义传输层)
  - [UDP 客户端](#udp-客户端)
- [配置与多实例托管](#配置与多实例托管)
  - [加载 ServerOptions](#加载-serveroptions)
  - [多实例启动与托管](#多实例启动与托管)
  - [热重载与持久化运行时变更](#热重载与持久化运行时变更)
- [性能与调优](#性能与调优)
  - [独立工作线程池](#独立工作线程池)
- [路线图](#路线图)
- [许可证](#许可证)

## 功能特性

**核心服务端与分包**

- **协议过滤器**：内置按行、按结束符、定长、定长包头带长度字段、首尾标记、透传、多阶段 `PackagePartsFilter` 以及复用 `tokio_util::codec` 的 `CodecFilter`（`codec` feature）；支持连接中途切换协议，以及通过 `builder_with_context` / `FilterFactory` 按连接选择过滤器。
- **会话**：轻量可克隆的 `Session` 句柄，支持带类型的 `SessionState`、`Extensions` 扩展表、共享 `.service(T)`、自定义 `SessionStore` 以及认证后的业务键绑定（`bind_key` / `get_by_key`）。
- **命令与过滤器**：按 key 分发的 `Commands`，支持前后 `CommandFilter`、单次调用上下文 `CommandContextFilter`、任意包映射（`commands_with`）、JSON 命令（`json` feature）以及基于 `#[command]` 属性宏的自动发现与分组注册（`command-discovery` feature）。
- **中间件**：按 `order()` 排序的会话 `Middleware`，覆盖服务启停与会话建立/关闭生命周期，并可在准入阶段拒绝连接。
- **包处理与容错**：每个会话支持串行或并发包处理、跨会话 `PackageHandlingScheduler`，内置包处理、空闲、握手、发送与关闭超时，以及 `on_error` / `on_error_with_context` 和全链路 panic 隔离（绝不拖垮服务）。
- **低开销 I/O 与内存安全**：单任务内联批量写出与背压、发送超时、直接写入发送缓冲区（`send_with` / `send_fmt!` / `send_vectored`）、线程本地缓冲区复用、空闲会话零缓冲占用；全工作区零 `unsafe`（`unsafe_code = "forbid"`）。

**传输层、安全与流包装层**

- **TLS 与代理透传**：基于 `rustls` 的 TLS 与双向 TLS（`tls` feature）、负载均衡器后的 PROXY protocol v1/v2，以及每监听器独立的 TCP keepalive、收发缓冲区大小与 `SO_REUSEPORT`（`reuse_port`）。
- **任意传输层与协议移交**：内置 Unix 域套接字、自定义 `Listener` / `ListenerFactory`、外部连接接入（`serve_connection`）、`session.detach()` 协议移交、`StreamLayer`（内置 `GzipLayer`）与自定义 `ConnectionFactory`。
- **UDP / KCP / QUIC**：内置 UDP 会话路由（`udp` feature）、KCP 可靠有序流（`kcp` feature，支持标准模式与 .NET SuperSocket.Kcp Hello 握手）以及基于 `quinn` + `rustls` 的 TLS 1.3 多路复用 QUIC 双向流（`quic` feature）。

**应用层协议**

- **WebSocket（RFC 6455）**：建在同一个核心上的服务端与客户端，支持握手校验、子协议、命令分发、分片发送、`permessage-deflate` 压缩（`deflate` feature）、自定义扩展（`WebSocketExtensionFactory`）、接管已升级连接（`serve_upgraded`）及独立 `WebSocketCodec` / `WebSocketStream`，并与 `tokio-tungstenite` 做过互通测试。
- **HTTP/1.1 与 SSE（`http` feature）**：轻量级 HTTP/1.1 服务端，支持 keep-alive、分块正文、RFC 9112 报文定界校验、关闭定界流式响应（`HttpStreamWriter`）以及带空闲心跳的 Server-Sent Events（`SseWriter`）。

**客户端**

- **EasyClient**：参照 SuperSocket `EasyClient` 设计，支持可复用 `ClientBuilder`、拉取与后台回调（`start_receive`）模式、`TypedClientSender` 与 `Connector` / `ConnectorChain`（TCP、HTTP CONNECT / SOCKS4 / SOCKS5 代理、TLS、Gzip，以及 KCP / QUIC 等自定义 `.transport(...)`）。
- **数据报与 WebSocket 客户端**：`UdpClient` 与 `DatagramFilter`（位于 `client` feature 下），以及 `WebSocketClient`。

**配置与运维**

- **配置管理**：支持从 TOML / JSON 配置文件加载 `ServerOptions` 并通过 `SUPERSOCKET__*` 环境变量覆盖（`config` feature）。
- **多实例托管与热重载**：`Bootstrap` 与 `ServerHost`（`config` feature）支持按名称托管多个实例、配置文件热重载、已有连接在线生效与优雅排空，以及持久化运行时 `add` / `update` / `remove`。
- **可观测性与优雅停机**：集成 `tracing` 日志，内置 Ctrl+C / SIGTERM 优雅停机信号（`shutdown_signal`）。

## 快速开始

### 安装依赖

目前只有预览版。Cargo 不会自动选择预发布版本，需要写明预览版号：

```toml
[dependencies]
supersocket = "0.1.0-preview.1"
# 按需启用可选 feature，例如：
# supersocket = { version = "0.1.0-preview.1", features = ["tls", "websocket", "config"] }
# 或者直接使用 main 分支的最新代码：
# supersocket = { git = "https://github.com/interface95/supersocket-rs" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

`supersocket` 默认不开启任何可选 feature。核心 TCP / Unix 服务端、内置协议过滤器、会话、命令、中间件与 PROXY protocol 无需额外 feature 即可使用；需要 TLS、客户端、WebSocket、配置、UDP/KCP/QUIC 或 HTTP 时按需开启对应 feature。

### Feature 开关

| Feature | 依赖 / 联动 | 说明 | `prelude` 导出 |
|---|---|---|---|
| `tls` | 服务端 TLS；配合 `client` 启用 `TlsConnector`，配合 `websocket,client` 启用 `wss://` | 基于 `rustls` 的 TLS 与双向认证（`TlsInfo`、`TlsOptions::with_config`） | — |
| `config` | — | 从 TOML/JSON 与环境变量加载 `ServerOptions`；`Bootstrap` / `ServerHost` 热重载与运行时管理 | `Bootstrap`、`ServerConfig` |
| `client` | 与 `websocket` / `kcp` / `quic` / `tls` / `gzip` 组合时解锁对应客户端能力 | `EasyClient`、`UdpClient`、`Connector` / `ConnectorChain`、`TypedClientSender` | `EasyClient`、`ClientSender` |
| `proxy` | 自动开启 `client` | `HttpConnector`（CONNECT）、`Socks4Connector`、`Socks5Connector`、`ProxyConnector` | *（继承 `client`）* |
| `websocket` | 可配合 `client` / `tls` / `deflate` / `json` / `command-discovery` | RFC 6455 `WebSocketServer`、子协议、命令、自定义扩展、`WebSocketUpgrade`、独立 `WebSocketCodec` / `WebSocketStream` | — |
| `deflate` | 自动开启 `websocket` | RFC 7692 `permessage-deflate`（`CompressionOptions`），服务端与（配合 `client`）客户端均支持 | — |
| `gzip` | 配合 `client` 解锁 `GzipConnector` | 连接双向 gzip 压缩（`GzipLayer`） | — |
| `codec` | — | `CodecFilter`，将任意 `tokio_util::codec::Decoder` 作为协议过滤器运行 | — |
| `command-discovery` | 配合 `websocket` 解锁 `WebSocketCommands::discover*` | `#[command]`、`#[command_filter]`、`Commands::discover`、`Commands::discover_group` | `command`、`command_filter` |
| `json` | 配合 `websocket` 解锁 `JsonWebSocketCommand` | 正文为 JSON 的命令 `JsonCommand` / `Json` | — |
| `udp` | 仅用于服务端（`UdpClient` 属于 `client`） | `UdpListener`、`UdpListenerFactory`、`SessionKey`、`RouteResolver` | `UdpServerBuilderExt` |
| `kcp` | 配合 `client` 解锁 `KcpConnector` | UDP 上的可靠有序 KCP 流（`KcpListener`、`KcpConfig`、`KcpHandshake`） | `KcpServerBuilderExt` |
| `quic` | 配合 `client` 解锁 `QuicClientConfig` / `QuicConnector` / `QuicConnection`（内置 `quinn` + `rustls`，不依赖 `tls` feature） | UDP 上的 TLS 1.3 多路复用 QUIC 流（`QuicListener`、`QuicServerConfig`、`QuicInfoExt`） | `QuicServerBuilderExt` |
| `http` | — | HTTP/1.1 `HttpFilter`、`HttpRequest`、`HttpResponse`、`HttpStreamWriter`、`SseWriter` | — |

### 运行示例

[`crates/supersocket/examples`](crates/supersocket/examples) 里包含 22 个可直接运行的示例。基于行的示例（`LineFilter` / `CommandLineFilter`）要求以 `\r\n`（CRLF）结尾，可以用 `printf 'hello\r\n' | nc 127.0.0.1 4040` 测试：

**核心服务端**

```sh
cargo run --example echo_server        # printf 'hello\r\n' | nc 127.0.0.1 4040
cargo run --example command_server
cargo run --example discovery_server --features command-discovery
cargo run --example session_server     # 自定义会话、命令与中间件配合使用
cargo run --example custom_protocol
cargo run --example live_chat
cargo run --example switch_protocol    # 第一行选择 TEXT 或 BINARY
cargo run --example stdio_server       # 在标准输入输出上跑命令
```

**安全与配置**

```sh
cargo run --example tls_echo_server --features tls                   # 未传参数时自动生成自签证书，也可传 -- cert.pem key.pem
cargo run --example config_server --features config
cargo run --example bootstrap --features config                      # 可选：-- servers.toml
```

**传输层**

```sh
cargo run --example udp_echo_server --features udp                   # printf 'hello\r\n' | nc -u 127.0.0.1 4040
cargo run --example kcp_echo_server --features kcp                   # 追加 -- supersocket 使用 Hello 握手
cargo run --example kcp_echo_client --features kcp,client            # 先运行 kcp_echo_server；可追加 -- supersocket
cargo run --example quic_echo_server --features quic                 # 未传参数时自动生成自签证书，也可传 -- cert.pem key.pem
cargo run --example quic_echo_client --features quic,client          # 先运行 quic_echo_server；可选：-- cert.pem
```

**应用层协议**

```sh
cargo run --example websocket_echo_server --features websocket       # 或 --features websocket,deflate
cargo run --example websocket_chat --features websocket
cargo run --example websocket_client --features websocket,client     # 先运行 websocket_echo_server；可加 ,deflate 或传入 URL 参数
cargo run --example http_server --features http                      # curl -N http://127.0.0.1:8080/events
```

**客户端**

```sh
cargo run --example echo_client --features client                    # 先运行 echo_server
cargo run --example proxy_client --features proxy -- 127.0.0.1:1080 example.com:80
```

此外，`bench_echo` 和 `bench_pipeline` 是压测用服务端，构建与运行方式见 [`tools/bench`](tools/bench/README.md)。

## 架构与工作区

### 连接生命周期

每条进入服务端的连接按以下管线流转：

```text
Listener / accept（max_connections 名额）
  -> TCP 选项与 configure_socket
  -> PROXY protocol v1/v2
  -> on_accept
  -> TLS 握手
  -> StreamLayer（全局 -> 单监听器）
  -> ConnectionFactory（单监听器覆盖全局）
  -> SessionState -> FilterFactory -> PipelineFilter::set_context
  -> Middleware::register_session
  -> [可选 require_handshake 直至 complete_handshake()]
  -> SessionContainer + on_connected
  -> PackageReader + PipelineFilter
       -> [PackageHandlingScheduler]
       -> PackageHandler / Commands
       -> SendQueue（单任务内联批量写出）
  -> closing 钩子 -> 排空发送队列 -> 移出 SessionContainer
  -> Middleware::unregister_session -> on_closed
```

连接拿到名额后，`handshake_timeout` 统一约束从 PROXY protocol 头读取、TLS 握手、流包装层、`ConnectionFactory`、`Middleware::register_session` 到可选协议握手完成的全部阶段。所有用户回调均运行在 panic 隔离之下（`catch_panic` / `catch_panic_sync`），单个连接异常不会影响其他连接；会话空闲时自动释放读写缓冲区。

### 工作区 Crate 一览

| Crate / 目录 | 说明 |
|---|---|
| `supersocket` | 门面 crate，统一 re-export 核心类型、可选协议模块与 `prelude` |
| `supersocket-proto` | 协议分包层（`PipelineFilter`、内置过滤器、`PackagePartsFilter`、`PackageEncoder`、`TextPackage`、`CommandPackage`、`ProtocolError`）——**默认不依赖 `tokio`**（仅可选 `codec` feature 引入 `tokio-util`） |
| `supersocket-connection` | 底层连接读写器（`PackageReader`）、单任务内联批量 `SendQueue` / `QueueWriter`、`Rewind`、可选 `gzip` 流、`send_fmt!` 与 panic 隔离 |
| `supersocket-server` | 核心服务端、会话、命令、中间件、调度器、TLS、PROXY protocol、配置与 `Bootstrap` / `ServerHost` |
| `supersocket-client` | `EasyClient`、`UdpClient`、`TypedClientSender`、`Connector` / `ConnectorChain` 与代理连接器 |
| `supersocket-macros` | `#[command]` 和 `#[command_filter]` 过程宏，用于启动期命令自动发现（`command-discovery` feature） |
| `supersocket-websocket` | RFC 6455 WebSocket 服务端、客户端、`permessage-deflate`、自定义扩展与独立编解码器 |
| `supersocket-udp` | `UdpListener`、`UdpListenerFactory`、`SessionKey` 与异步 `RouteResolver` |
| `supersocket-kcp` | 基于 UDP 的 KCP 监听器、连接器与 SuperSocket.Kcp Hello 握手 |
| `supersocket-quic` | 基于 `quinn` + `rustls` 的 QUIC 监听器、连接器、`QuicInfoExt` 与多路复用 `QuicConnection` |
| `supersocket-http` | 轻量级 HTTP/1.1 请求过滤器、响应编码、流式响应与 Server-Sent Events |
| [`tools/bench`](tools/bench) | 压测客户端与对比工具（`supersocket-bench`） |
| [`fuzz/`](fuzz) | 5 个 `cargo-fuzz` 目标：`proto_filters`、`proxy_protocol`、`websocket_handshake`、`websocket_server`、`websocket_client` |

## 核心服务端指南

### 协议过滤器

| 过滤器 | 分包方式 | 包类型 |
|---|---|---|
| `LineFilter` | 以 `\r\n` 结尾的行 | `TextPackage` |
| `CommandLineFilter` | `KEY 参数1 参数2\r\n` | `CommandPackage` |
| `TerminatorFilter` | 任意字节结束符 | 自定义 |
| `FixedSizeFilter` | 固定字节长度 | 自定义 |
| `FixedHeaderFilter` | 定长包头里带包体长度 | 自定义 |
| `BeginEndMarkFilter` | 首尾标记 | 自定义 |
| `TransparentFilter` | 不分包（每次读取即为一个包） | `Bytes` |
| `PackagePartsFilter` | 跨多个读取阶段组装同一个包 | 自定义 |
| `CodecFilter`（`codec` feature） | 复用任意 `tokio_util::codec::Decoder` | 解码器 `Item` |

带定长包头的二进制协议，实现 `FixedHeaderProtocol` 即可：

```rust
use supersocket::{FixedHeaderFilter, FixedHeaderProtocol, bytes::Bytes, prelude::*};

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

多阶段协议可以实现 `PackagePartsProtocol`，再用 `PackagePartsFilter::new(protocol)` 驱动；也可以实现可复用的 `PackagePartReader`，通过 `PackagePartsFilter::from_parts(init, finish)` 动态串联各个读取阶段。各阶段共享一个尚未完成的包，通过 `PartContext` 检查剩余长度预算，并返回 `PartStep::NeedMore`（保留当前进度）、`PartStep::Next`（交给下一阶段）或 `PartStep::Complete`（产出完整包）。`PackagePartsOptions` 的 `max_package_length` 累计各阶段已消费的字节，`max_transitions`（默认 `32`）限制连续不读数据的阶段切换次数；整个包至少要消费 1 个字节。

其他协议直接实现 `PipelineFilter`。在 `next_filter` 里返回另一个过滤器，连接就会切换过去，协议升级就是这么做的；单包后直接切换还可以用 `PipelineFilterExt::then_switch_to` 简化。[`switch_protocol`](crates/supersocket/examples/switch_protocol.rs) 示例里，连接的第一行决定后面用文本协议还是二进制协议。

内置过滤器的解码函数可以是带状态的闭包（例如持有特定文本编码）。启用 `codec` feature 后，`CodecFilter` 能把任意 `tokio_util::codec::Decoder`（如 `LengthDelimitedCodec`）当作协议过滤器使用；对端关闭发送后，适配器会反复调用 `decode_eof` 直到取完所有尾包。自定义协议也可以实现 `PipelineFilter::filter_eof`，默认行为仍丢弃 EOF 处不完整的包。

需要按连接选择协议时，使用 `Server::builder_with_context`。服务端先创建会话状态，再调用过滤器工厂；工厂可从 `FilterContext` 读取 `ctx.session_id()`、`ctx.connection()` 和 `ctx.state::<S>()`。如果需要返回不同类型的过滤器，实现 `FilterFactory<P>` 并使用 `Server::builder_with_factory`，要求各过滤器产出相同的包类型 `P`。初始过滤器和 `next_filter` 选出的后续过滤器都会通过 `PipelineFilter::set_context` 收到同一份会话状态：

```rust
use supersocket::TerminatorFilter;

Server::builder_with_context(|ctx| {
    let end = if ctx.connection().local_addr().port() == 4040 { "##" } else { "\r\n" };
    TerminatorFilter::new(end, TextPackage::decode)
})
```

### 会话

`Session` 是很轻的可克隆句柄，可以克隆到其他任务里随时调用 `send`，并发发送的数据不会交错。会话状态是实现了 `SessionState` 的类型，其字段可通过解引用直接在会话上访问：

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
    .session::<Chatter>() // 要在注册处理函数、命令、中间件、存储或调度器之前调用
```

会话状态可以用 `.session::<S>()` 按 `Default` 创建，也可以用 `.session_with(|connection| S { .. })` 根据连接信息（地址、PROXY protocol 信息、TLS 客户端证书等）创建。`ServerBuilder::on_connected` 与 `on_closed` 分别在 `SessionState` 的同名钩子之后运行。

`session.server().sessions()` 返回当前服务端的会话容器，可用于查询和广播。广播不应被最慢的客户端拖住：`try_send` 有缓冲空间就立即入队，满了则返回 `WouldBlock`；`for_each` 持有容器锁快速遍历而不创建快照，回调中不可再回查容器：

```rust
session.server().sessions().for_each(|other| {
    let _ = other.try_send(&line); // 不再读数据的客户端会被跳过
});
```

`sessions().find(...)` 会先取得一份快照，因此在筛选回调里可以安全回查其他会话；只做快速遍历且无需回查容器时使用 `for_each`。选择会话状态后，可用 `.session_store(store)` 替换默认的内存存储。自定义 `SessionStore<S>` 提供同步的插入、移除、按 ID 查询和遍历操作，应保持短小且避免在其中执行阻塞 I/O；框架负责登记、计数与关闭清理。

认证完成且会话已进入 `Connected` 状态后，可调用 `session.bind_key(device_id)` 绑定业务键，再通过 `server.info().sessions().get_by_key(device_id)` 查询。业务键区分大小写，传入空键或会话尚未处于 `Connected` 状态时返回 `false`。每个会话最多绑定一个键；新会话绑定同一个键时会直接接管映射而不会关闭旧会话，旧会话随后关闭也不会清除新绑定。会话关闭或 `detach` 时绑定会自动释放，也可调用 `session.unbind_key()` 主动解绑。

直接编码进发送缓冲区可减少中间分配：`send_with` / `try_send_with` 对应 SuperSocket 带 `PipeWriter` 回调的 `SendAsync`，`send_vectored` / `try_send_vectored` 可无拼接地一次入队多个切片，`send_package(&encoder, &package)` 复用 `PackageEncoder`，而 `supersocket::send_fmt!`（位于 `supersocket::send_fmt`，不在 `prelude` 中）直接向发送缓冲区格式化文本，不经过中间 `String`：

```rust
use supersocket::send_fmt;

session.send_with(|buf| encoder.encode(&reply, buf)).await?;
send_fmt!(session, "OK {} items\r\n", items.len()).await?;
```

其他常用会话能力：

- `session.extensions()` 提供按类型存取的扩展表（`insert`、`get`、`with`、`remove`、`contains`），适合中间件附加数据。
- `.service(value)` 注册的服务级共享依赖，可在处理器或命令中通过 `session.server().service::<T>()` 取得。
- `session.status()` 返回 `SessionStatus`（`Connecting`、`Connected`、`Closing`、`Closed`）；为会话 spawn 的后台任务可等待 `session.closed().await` 随会话一起退出；主动关闭调用 `session.close(CloseReason)`；单向推送流（如 SSE）可调用 `session.stop_dispatching()` 停止后续入站包分发同时保持写入端打开。

### 命令与过滤器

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
        .add(Secret.with_filter(RequireLogin)) // 只作用于单个命令的过滤器
        .filter(Timing);                        // 作用于所有命令的过滤器
    commands.on_unknown(async |session, package| {
        session.send(format!("unknown command {}\r\n", package.key)).await?;
        Ok(())
    });
})
```

`CommandFilter` 实现 `on_executing` 和 `on_executed`：`on_executing` 返回 `false` 会跳过命令本身、后续过滤器以及 `on_executed`；放行后 `on_executed` 收到命令执行结果。

需要在命令完成后读取本次调用的状态时，使用 `commands.filter_with(project, after)` 或单命令的 `command.with_projected_filter(project, after)`：`project` 在命令取得包所有权前借用包并返回 `Some(state)`，`after` 收到配对的同一份状态和执行结果；返回 `None` 则跳过命令。需要异步钩子时，实现 `CommandContextFilter` 并通过 `filter_with_context` 或 `with_context_filter` 安装。其回调接收 `CommandContext`（提供 `session()`、`key()`、`command_name()`、`command::<C>()`），且即使命令发生 panic，`on_executed` 仍会被调用以完成收尾。

通过 `commands_with` 可把任意包类型映射为实现了 `KeyedPackage` 的包再分发给命令，对应 SuperSocket `UseCommand` 的 `IPackageMapper`。开启 `json` feature 后，可使用 `supersocket::{Json, JsonCommand}` 在命令执行前自动反序列化 JSON 正文，对应 `JsonAsyncCommand<T>`（空正文或纯空白正文会按 JSON `null` 解码，因此 `Option<T>` 可直接接收）：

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

// 形如 `LOGIN {"user": "alice"}` 的行：第一个词是 key，其余是正文。
Server::builder(LineFilter::default).commands_with(
    |line| CommandPackage::decode(Bytes::from(line.text)).map(Some),
    |commands| {
        commands.add(Json(Login));
    },
)
```

#### 自动发现命令

开启 `command-discovery` feature 后，在 `Add` 和 `Secret` 结构体上加上 `#[command]`，保留原有的 `AsyncCommand` 实现，即可在启动时按组自动注册，无需逐个调用 `add`：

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

写在 `#[command]` 下方的 `#[command_filter(expr)]` 无需单独导入。每个属性为当前命令添加一个 `CommandFilter`，按从上到下的顺序执行。上例先执行 `RequireLogin`，未登录时跳过 `Audit` 和 `Secret`。放行后，`Secret` 执行完会依次调用 `Audit` 和 `RequireLogin` 的 `on_executed`。如果同时指定 `#[command(filter = expr)]`，该过滤器在最外层，最先进入、最后退出。

- `discover()` 只加载未分组的命令，`discover_group("admin")` 只加载对应分组，分组本身不做鉴权。
- 可以在同一闭包里与 `add(...)` 混用，以注册需要传入运行时依赖的命令；重复的 key 会在配置时触发 panic。
- 只有编译并链接进目标二进制的模块才会参与发现，新文件仍需通过 `mod` 引入；如果命令定义在独立 crate 中且启动程序没有直接引用其中类型，可用 `use my_commands as _;` 触发链接。完整示例见 [`discovery_server.rs`](crates/supersocket/examples/discovery_server.rs)。
- `#[command]` 默认匹配 `package = CommandPackage` 和 `state = ()`，可用 `package = MyPacket, state = MyState` 指定其他类型，仅在两者均匹配时注册；单元结构体直接实例化，无需实现 `Default`，带字段的命令结构体则需要实现 `Default`。
- 支持 `key = "SUM"`（字符串字面量或任意表达式）覆盖注册 key，开启对应 feature 后支持 `json`（`JsonCommand`）、`websocket`（`WebSocketCommand`）及两者组合（`JsonWebSocketCommand`），也支持用 `crate_path = ...` 指定重导出路径。`#[command]` 仅适用于不含泛型参数的具体结构体，结构体上的 `#[cfg(...)]` 条件编译属性会自动保留。

### 中间件

`Middleware<S>` 可以介入服务端启停和每个会话的建立与关闭：

- 多个中间件在 `start` 与 `register_session` 中按 `order()` 升序执行（默认 `0`）；`unregister_session` 与启动失败回滚按逆序执行；正常停机时 `shutdown` 在所有会话结束后执行。
- `start(&ServerInfo)` 在监听器绑定之后运行，返回错误会中止启动并回滚已启动的中间件；`shutdown(&ServerInfo)` 在所有会话停止之后运行。
- `register_session` 在 `handshake_timeout` 约束下运行，返回 `false` 会直接拒绝会话且不触发连接/关闭事件；若后续中间件拒绝、panic、超时或取消，已放行的前置中间件会按逆序收到 `unregister_session` 回滚。
- 会话正常关闭时，所有已放行的中间件按逆序收到 `unregister_session`。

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

会话是并发建立的，因此限流中间件必须维护自己的原子计数，不能依赖 `session_count()`（它只统计已完成注册的会话）。

### 综合示例：自定义会话、命令与中间件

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

命令名使用大写；昵称允许 1–32 个 ASCII 字母、数字或下划线。`NAME` 只是设置当前连接的演示昵称，不做身份认证。未设置昵称时，`WHOAMI` 返回 `OK name=anonymous`；未知命令返回 `ERR unknown command`；`QUIT` 发完告别消息后关闭连接。

在三个终端分别执行 `nc 127.0.0.1 4040` 并保持连接，第三个会收到 `ERR server busy` 后断开；关闭任一已放行连接后，新连接又能进入。服务端日志可观察中间件准入、会话连接、命令过滤、名额释放和会话关闭；Ctrl+C 会优雅关闭整个服务。需要换端口时运行 `cargo run --example session_server -- 127.0.0.1:4041`，客户端使用相同端口。

### 包处理、错误、超时与调度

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

默认采用 `PackageHandling::Serial`，每个会话按收包顺序一次处理一个包；设为 `PackageHandling::Concurrent { max_in_flight }` 后，单个会话最多同时在工作线程上执行 `max_in_flight` 个处理器。未注册 `on_error` 时，处理器错误会记录日志并让会话继续运行；已注册的 `on_error` 自身也受 `package_handling_timeout` 限制。会话开始关闭时，`on_error` 可能被跳过，正在等待发送队列的错误回调也可能被取消，因此必须执行的清理逻辑请放在 `Drop` 中。

如果错误回调需要知道出错的请求上下文，用 `on_error_with_context(extract, handler)` 替换 `on_error`。提取器在调度前借用原包，每次调用携带独立数据，同一会话并发执行同名命令时不会串用标识；请只提取必要字段，避免复制整个包。若提取器发生 panic，会话会以 `CloseReason::InternalError` 关闭：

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

除了闭包处理器，也可以实现 `PackageHandler` trait（其 `closing` 钩子可在会话关闭前排入告别消息），并配合 `ServerBuilder::require_handshake()` 使用：在处理器调用 `session.complete_handshake()` 之前，会话不会加入会话容器，也不会触发 `on_connected`；握手包按串行方式处理并受 `handshake_timeout` 约束（WebSocket 等协议正是基于这两项能力构建）。

用 `.package_handling_scheduler(policy)` 可以安装跨会话共享的 `PackageHandlingScheduler`（例如限制全服并发处理器数量）。调度器通过 `task.session()` 和 `task.package()` 做决策，并调用 `task.run().await` 执行原处理器。握手包会跳过调度器；排队与处理共用 `package_handling_timeout`；会话关闭时会取消排队；并发模式下，包到达调度器的顺序可能与收包顺序不同。

`idle_session_timeout` 会关闭在指定时长内既未收到也未发出任何数据的会话，因此只向外推送数据的会话（如 Server-Sent Events）不会被误判为空闲。`session.last_received_time()` 和 `session.last_sent_time()` 分别记录两者的时间戳；发送空数据或编码器未写入任何字节时不会重置空闲计时。

**`ServerOptions` 默认值速查表：**

| 字段 | 默认值 | 说明 |
|---|---|---|
| `name` | `"supersocket"` | 服务名称，用于日志与托管标识 |
| `listeners` | `[]` | TCP / Unix 监听地址列表 |
| `max_package_length` | `1 MiB` | 单包最大字节数（含帧头与分阶段已消费字节），必须大于 `0` |
| `receive_buffer_size` | `4 KiB` | 单次读块大小；服务端会拒绝 `0` |
| `package_handling_timeout` | `30s` | 单包处理（含调度排队）以及挂起中的 `on_error` 回调超时，必须大于 `0` |
| `package_handling` | `Serial` | `Serial` 或 `Concurrent { max_in_flight }`（`max_in_flight > 0`） |
| `idle_session_timeout` | `None` | 收发均沉默超过该时长后关闭会话 |
| `clear_idle_session_interval` | `2m`（`120s`） | 开启空闲超时后的扫描间隔 |
| `send_timeout` | `None` | 对端停止接收数据时关闭会话的超时 |
| `send_buffer_limit` | `64 KiB` | 单会话发送队列背压阈值（`0` 表示一次只排一条） |
| `close_timeout` | `5s` | 关闭时排空已排队数据的最长时间 |
| `handshake_timeout` | `10s` | 拿到名额后完成接入与握手的整体超时 |
| `max_connections` | `None` | 最大并发连接数（含握手中连接），`Some(0)` 非法 |

### 服务生命周期、限流与停机

```rust
Server::builder(LineFilter::default)
    .on_accept(|connection| !banned(connection.remote_addr().ip())) // 在 PROXY 解码后、TLS 之前执行
    .configure(|options| {
        options.max_connections = Some(10_000); // 限制正在服务的连接数
        options.handshake_timeout = Duration::from_secs(10); // 拿到名额到完成握手的整体时限
    })
```

`on_accept` 在 PROXY protocol 头解码之后、TLS 握手与流包装层之前运行，因此看到的 `remote_addr()` 已是客户端地址，且对 TCP、Unix、自定义监听器和 `serve_connection` 均生效。

达到 `max_connections` 上限时，每个监听器最多暂存一条已接受、等待空位的连接，其余连接留在系统监听队列中；等待空位的时间不计入 `handshake_timeout`。一旦拿到名额，`handshake_timeout` 统一覆盖 PROXY protocol 头读取、TLS 握手、流包装层、`ConnectionFactory`、`Middleware::register_session` 以及可选的协议握手。

`Server::status()` 返回 `ServerStatus`（`Idle`、`Starting`、`Running`、`Draining`、`Stopping`、`Stopped`）。在绑定监听器和启动中间件期间状态为 `Starting`，`serve_connection()` 在启动成功后才接受连接；若启动期间请求停机，`shutdown()` 会等待启动过程完成回滚。会话开始关闭时，仍在等待的 `on_connected` 会被取消，跨 `await` 持有的资源应通过 `Drop` 释放。

滚动重启时，调用 `stop_accepting()` 关闭所有监听器（状态转为 `Draining`），让已有会话自然跑完，排空期间仍可通过 `serve_connection()` 交入外部连接。`run()` 在收到 `shutdown_signal()`（Ctrl+C 或 SIGTERM）后优雅停机，`run_until(signal)` 运行至自定义 future 完成。`Server` 实现了 `Clone`，其他任务可通过克隆句柄查询状态或触发关闭。

在会话或中间件中可通过 `ServerInfo::status()`（`session.server().status()`）读取服务状态。`session.close_reason()` 返回首次记录的关闭原因；停机取消时 `session.closed().await` 可能先于连接任务记录原因被唤醒，此时查询仍可能返回 `None`。

`on_started` 在监听器与中间件启动完成后按注册顺序执行：`start()` 与 `run()` 会在后台调度这些回调后返回，而 `start_async().await` 会等待全部启动回调执行完毕；停机会取消尚未完成的 `on_started` 回调。所有连接与中间件结束后，`on_shutdown` 按注册逆序执行，适合等待后台任务收尾；所有并发调用 `shutdown().await` 的调用方都会等待清理结束。请在清理回调内自行限制耗时，并避免递归等待同一服务停机。

## 传输层、安全与流包装层

### TLS

开启 `tls` feature 后，为监听地址配置 PEM 格式的证书链与私钥即可启用 TLS（TCP 和 Unix 域套接字监听器均支持）：

```rust
use supersocket::{ListenOptions, TlsOptions};

.configure(|options| {
    options.listeners.push(ListenOptions {
        tls: Some(TlsOptions::new("cert.pem", "key.pem")),
        ..ListenOptions::new("0.0.0.0:4443")
    });
})
```

TLS 握手在每条连接自己的任务中执行，慢客户端不会阻塞接受新连接，并与其余建连步骤共享 `handshake_timeout`。

需要双向 TLS（客户端证书认证）时，配置签发客户端证书的 CA；会话中可通过 `session.tls_info()` 读取 `TlsInfo` 的 `peer_certificates()`、`alpn_protocol()`、`server_name()` 和 `protocol_version()`：

```rust
let tls = TlsOptions {
    client_ca: Some("clients.pem".into()),
    client_auth_optional: false, // 设为 true 时，未出示证书的客户端也会被接受
    ..TlsOptions::new("cert.pem", "key.pem")
};
// 处理函数里：session.tls_info().unwrap().peer_certificates()
```

需要自定义 ALPN、按 SNI 选择证书或自定义校验器时，可用 `TlsOptions::with_config(Arc::new(server_config))` 传入完整的 `rustls::ServerConfig`。注意该方式不能同时设置 `cert`、`key`、`client_ca` 或 `client_auth_optional = true`（校验时会拒绝冲突配置）。

### PROXY Protocol 与 TCP 套接字调优

部署在 HAProxy、nginx 或 AWS Network Load Balancer 后面并开启 PROXY protocol 时，在对应监听地址打开 `proxy_protocol: true`。服务端会同时识别 v1 与 v2 头，将客户端真实地址写入 `session.remote_addr()`（`on_accept` 与中间件一开始即可看到），并把完整头信息放在 `session.proxy_info()`（提供 `version()`、`command()`、`source()`、`destination()`、`proxy_addr()`、`tlvs()`）。缺少或携带非法头的连接会被直接关闭，请只在仅允许经代理访问的监听地址上启用。

```rust
ListenOptions {
    proxy_protocol: true,                         // 支持 v1 和 v2；同时开 TLS 时先读头再握手
    keepalive: Some(Duration::from_secs(60)),     // TCP keepalive
    socket_receive_buffer_size: Some(256 * 1024), // SO_RCVBUF；发送缓冲区用 socket_send_buffer_size
    backlog: 1024,                                // 默认 1024
    no_delay: true,                               // 默认 true（禁用 Nagle 算法）
    ..ListenOptions::new("0.0.0.0:4040")
}
```

设置 `reuse_port: true` 会在绑定前开启 `SO_REUSEPORT`，允许多个服务端（如每核单线程运行时）监听同一个 TCP 地址，由内核（如 Linux）分发新连接。该选项在除 Solaris、illumos、Cygwin 和 NuttX 以外的 Unix 系统上生效，在其他平台以及 Unix 域套接字监听器上会被忽略。注意开启后误启动的第二个同端口副本也会绑定成功而不是报 `AddrInUse`，且内核可能将流量分给它。其他 TCP 选项可通过 `ServerBuilder::configure_socket(|stream| ...)` 在每条新连接上自定义设置。

### Unix 套接字、自定义监听器与流包装层

#### Unix 域套接字与自定义监听器

除了 TCP，监听器还支持 Unix 域套接字以及任意实现了 `Listener`（对应 SuperSocket `IConnectionListener`）的自定义传输层：

```rust
Server::builder(LineFilter::default)
    .listen("0.0.0.0:4040")
    .listen_unix("/tmp/app.sock") // 配置文件中写 `path = "/tmp/app.sock"`
    .listener(my_listener)        // 任何实现了 `Listener` 的类型
```

自定义监听器接入的连接同样受 `max_connections`、`handshake_timeout` 和 `stop_accepting()` 管理。`start()` 返回 `Vec<ListenAddr>`（`Tcp`、`Unix` 或 `Other`），先列出内置 TCP / Unix 端点，再按注册顺序列出自定义监听器。绑定 Unix 套接字时，旧进程遗留的失效 socket 文件会被自动替换，仍在被其他进程监听的文件则会以 `AddrInUse` 失败；监听器关闭时自动删除该文件。

使用 `.listener_factory(factory)` 可将端口绑定推迟到 `start()` 时执行（接受 `ListenerFactory` 或返回 `io::Result<L>` 的闭包），每次启动都会重新创建；启动失败时会释放工厂创建的监听器，同时保留通过 `.listener(...)` 传入的预绑定实例供下次重试。需要依据最终生效的 `&ServerOptions` 动态绑定并通过 `ListenerSetup` 附加专属流包装层或连接工厂时，使用 `.listener_factory_with(bind, configure)`。

#### 外部连接接入与协议移交

运行中的服务端可以通过 `server.serve_connection(stream, ConnectionInfo::default())?` 逐条接管外部流，例如用 `tokio::io::join` 拼起来的 stdin/stdout（见 [`stdio_server`](crates/supersocket/examples/stdio_server.rs)）或外部 HTTP 服务升级后的连接；这类连接同样经过 `on_accept`、中间件、会话容器和优雅关闭，服务端甚至可以不配置任何监听器。若外部已完成协议握手（且服务端开启了 `require_handshake()`），可用 `serve_connection_with_handshake` 传入已解码的握手包、替换过滤器和预读字节。

需要把连接移交给其他协议或另一个服务端时，调用 `session.detach()`（对应 SuperSocket `DetachAsync`）：

```rust
let detaching = session.detach()?;
tokio::spawn(async move {
    if let Some(connection) = detaching.await {
        let _ = websocket_server
            .serve_connection(connection.into_stream(), ConnectionInfo::default());
    }
});
```

`detach()` 成功后，新发送以及仍在等待队列空间的发送会立即返回 `BrokenPipe`；写任务会在 `close_timeout` 内排空已入队数据，跳过 `PackageHandler::closing` 钩子，并以 `CloseReason::Detached` 关闭会话。实际移交在当前包处理器返回后发生，请务必在另一个任务中等待 `detaching.await`，否则会在处理器内死等。成功时返回包含读写半部与预读字节的 `Detached`（可调用 `into_stream()` 合并回单个流），移交失败时返回 `None`。若必须在当前包的精确边界切换协议，请使用串行处理或将 `max_in_flight` 设为 `1`；更高的并发上限允许框架提前分派后续包，交接时仅保留尚未消费的字节。

`session.detach()` 底层基于 `supersocket::connection`（`supersocket-connection`）提供的连接移交原语实现，编写自定义连接循环或支持协议切换的客户端时也可以直接使用：

- `SendQueue::seal()` 拒绝新的发送并唤醒正在等待缓冲空间的发送方，允许已进入的编码器完成写入，且在调用 `close()` 或 `detach()` 前写端继续运行。
- `SendQueue::detach()` 与 `close()` 一样停止接收新数据并唤醒写端和等待中的发送方，排空已入队批次，但**保持底层 `AsyncWrite` 传输打开**（跳过 `poll_shutdown`）。
- 通过 `SendQueue::writer(write_half, send_timeout)` 创建 `QueueWriter` 并调用 `poll_drain` 或 `finish().await` 排空队列，随后调用 `QueueWriter::into_inner()` 取回 `Option<W>`（若之前发生写入、刷新、超时或关闭错误导致传输已丢弃，则返回 `None`）。需要取回写端时请使用 `writer(...)`，不要使用会消耗写端的 `run_writer(...)`。
- `PackageReader::into_parts()` 返回 `(reader, buffered)`，分别给出底层 `AsyncRead` 以及已从套接字读出但尚未被过滤器消费的字节。
- `Rewind::new(buffered.freeze(), stream)` 将尚未消费的预读字节放回流前端（前缀为空或读完后立即释放缓冲区），同时写入操作直接透传到底层流。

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

// 排空已入队回复但不关闭底层传输，随后取回读写两端。
queue.detach();
writer.finish().await?;
let (read_half, buffered) = reader.into_parts();
let Some(write_half) = writer.into_inner() else {
    return Ok(());
};
let stream = Rewind::new(buffered.freeze(), read_half.unsplit(write_half));
```

#### 流包装层与单监听器定制

`StreamLayer`（对应 SuperSocket `IConnectionStreamInitializer`）在 TLS 握手之后包装连接。开启 `gzip` feature 后，内置的 `GzipLayer` 提供双向 gzip 压缩，客户端配合 `GzipConnector` 使用：

```rust
Server::builder(LineFilter::default).stream_layer(GzipLayer)
EasyClient::builder(LineFilter::default).connector(GzipConnector)
```

需要按监听端口差异化配置流包装层或 `ConnectionFactory` 时，可使用 `.listen_with` 或 `.configure_listeners`：

```rust
Server::builder(LineFilter::default)
    .listen_with("127.0.0.1:4040", |setup| setup.stream_layer(GzipLayer))
    .listen("127.0.0.1:4041")
```

TLS 握手完成后，先按注册顺序执行全局 `StreamLayer`，再执行该监听器的局部 `StreamLayer`，最后由 `ConnectionFactory` 生成读写两端（单监听器工厂优先于全局工厂，全局工厂同时覆盖自定义监听器与 `serve_connection`），全程共享 `handshake_timeout`。注意调用 `.options(options)` 会整体替换配置并清空之前通过 `.listen_with(...)` 注册的监听器设置，配置文件场景请在其后调用 `.configure_listeners(...)`。

### UDP

开启 `udp` feature 后，`UdpListener` 将无连接数据报按对端映射为会话（对应 SuperSocket `UseUdp()`），使协议过滤器、命令和中间件照常运行。UDP 没有断开握手，因此应配置 `idle_session_timeout` 清理沉默会话：

```rust
Server::builder(LineFilter::default)
    .on_package(echo)
    .configure(|options| options.idle_session_timeout = Some(Duration::from_secs(60)))
    .listen_udp("0.0.0.0:4040")
```

- **数据报大小与出站边界**：所有 `UdpListener` 默认忽略空（0 字节）数据报。入站数据报按 `max_datagram_size`（默认 64 KiB）截断后再计算会话键（Windows 接收缓冲至少 64 KiB 以保留发送方地址）；繁忙会话默认最多排队 `queue_capacity`（64）个数据报，超出则丢弃。出站默认会合并批量写入，超过 `max_send_size`（默认 8 KiB）时拆分为多个数据报发出。若需要每次非空发送（含 `send_vectored` 的多个切片）严格对应单个数据报且超限时直接失败，可在 `UdpListener` 上开启 `.preserve_datagram_boundaries(true)`（仅控制出站，入站仍由协议过滤器分包）。
- **自定义路由与异步解析**：`listen_udp` 使用默认的按地址键（`ByAddress`）与默认参数；如需定制，请通过 `.listener_factory(...)` 或 `.listener(...)` 构建 `UdpListener`。按顺序组合 `.keyed_by(...)`（同步提取候选键，对应 `IUdpSessionIdentifierProvider`）、`.expose_key()`（让工厂通过 `ConnectionInfo::transport_key::<T>()` 读取路由键；路由键来自不可信对端，仅能在业务认证后用于绑定会话）与 `.route_resolver(...)`（异步返回最终键或返回 `None` 丢弃数据报）。启用 `keyed_by` 或 `route_resolver` 后，回复会自动跟踪对端最新来源地址。路由解析默认并发 `route_resolve_concurrency(64)`、超时 `route_resolve_timeout(5s)`，每个来源地址在有界队列中保持接收顺序，队列满时会丢弃多余数据报；若需全局严格按接收顺序解析可设为 `1`，但慢查询会阻塞其他对端。
- **独立收包任务与错误恢复**：收包在独立任务中执行，等待新会话名额时不影响已有会话收发，超额新对端的首包会被丢弃。遇到可恢复的收包中断或对端重置错误时会保留已有会话并立即重试，连续失败时指数退避至最长 100 ms，成功收包后退避间隔重置；调用 `stop_accepting()` 后停止接入新会话，已有会话可继续排空。

### KCP

服务端开启 `kcp` feature（客户端再开启 `client` feature 以使用 `KcpConnector`），即可在 UDP 上获得可靠有序的字节流。`prelude` 按 feature 导出 `KcpServerBuilderExt` 与 `UdpServerBuilderExt`，分别注册 `KcpListenerFactory` 和 `UdpListenerFactory`。KCP 基于 UDP，可以与 TCP 共用相同端口号（普通 UDP 监听器仍需单独端口）：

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

- **握手模式**：默认的 `KcpHandshake::Standard` 由客户端生成会话标识（也可通过 `KcpConnector::conv` 指定非零值），`connect()` 成功仅表示本地套接字就绪，客户端发出首批数据后服务端才创建会话，需要确认对端在线时请为响应设置超时。与 .NET SuperSocket.Kcp 互通时，双方配置 `.handshake(KcpHandshake::SuperSocket)`（或在示例命令后追加 `-- supersocket`），客户端每 250 ms 重试发送 24 字节 Hello（命令字 `0x80`，`conv = 0`）直至服务端分配标识，随后每 250 ms 用该标识发送一次 KCP 窗口大小与窗口探测，直至服务端的 KCP 引擎应答，比 Hello 多一个往返。因此 `connect()` 在服务端接受会话后才返回，两步合计超过 `handshake_timeout` 时返回 `TimedOut`。达到 `max_connections` 的服务端可能先持有一个已接受的会话，等到有空位才运行 `on_connected`。
- **源地址校验**：SuperSocket 模式下，Hello 在受 `max_pending_connections` 限制的队列中等待，服务端只在接受连接期间应答。会话标识由客户端地址与监听器的随机密钥推导得出（类似 TCP SYN cookie）；应答之后紧接着发送一个 KCP 窗口探测，接受连接期间在 `handshake_timeout` 的 1/4、1/2 与 3/4 处各重发一次，因此每个 Hello 最多换来 5 个 24 字节的数据报。同时重发探测的应答最多 `max_pending_connections` 个，每个最长占用 `handshake_timeout` 的 3/4，因此每秒约 17 个（默认值下 3.75 秒内 64 个）始终不确认标识的 Hello（伪造的 Hello 即如此）就会让新的应答只得到第一个探测。`KcpConnector` 自行确认标识，但依赖探测确认的客户端（如协议由服务端先发言的客户端或 .NET 客户端）会因此失去对丢包的容忍。只有在 1 到 2 个 `handshake_timeout` 内从同一地址收到带该标识的首个数据段或窗口大小时才创建会话。窗口探测不会打开会话，所以伪造的源地址、乃至该地址上的 UDP 回显服务都无法打开会话，除非猜中 32 位标识：每个地址同一时刻有 8 个有效标识，盲猜每个数据报成功的概率为 8/2^32。已关闭会话的标识在 2 个 `handshake_timeout` 内既不会被再次接受也不会被再次分配，迟到的包无法重新打开它。每个地址在每个 `handshake_timeout` 周期内最多获得 4 个标识（含近期关闭会话的标识），从固定本地端口更频繁地重连的客户端要等到下一个周期，可能因此超时。任何 KCP 引擎都会用窗口大小应答服务端的探测，所以服务端先发言的协议中客户端无需先发送数据；但这类客户端收到应答就认为已连接，若其引擎错过全部探测，会话永远无法打开，请让客户端先发送数据或设置应用层超时。同理，伪造地址上若有对任意首包都建立会话的 KCP 端点，仍可能打开会话，如需排除请认证客户端或设置 `idle_session_timeout`。标准模式无法校验源地址：一个伪造源地址的数据报就能打开会话，直到连续 3 个保活周期没有收到对端包才关闭。两种模式均不提供加密与身份认证。
- **等待中的会话**：SuperSocket 模式下，会话在监听器中等待服务端接受期间（例如达到 `max_connections` 时）客户端可能已经放弃。服务端会立即接受在接受连接期间打开、或在其开始前不到 100 ms 打开的会话，不论负责接受的任务多晚被唤醒；其他会话先收到一个窗口探测，此后收到该会话除窗口探测以外的数据报才被接受，前提是该数据报到达于接受连接期间或此前不到 100 ms：更早的数据报可能来自此后已经放弃的客户端，检查会重新开始。等待中的 `KcpConnector` 每 250 ms 重发一次确认，任何 KCP 引擎都会应答探测。服务端在过半时重发探测，重发之后 `handshake_timeout` 的一半时间内没有收到这样的数据报则丢弃该会话，即从检查开始起 `handshake_timeout`；若重发到期时服务端没有在接受连接，则更晚。检查期间照常应答 Hello。同时检查的会话不超过 `max_pending_connections` 个，名额已满时，再有等待过的会话就直接丢弃，标识随之退役：其客户端的 `connect` 以 `TimedOut` 失败，从固定本地端口重连的客户端可能要等到下一个 `handshake_timeout` 周期。服务端长时间暂停接受连接之后尤其如此（例如达到 `max_connections` 的服务端在等长连接结束），因为暂停期间一直没有应答的客户端，其检查在恢复接受后还会再占半个 `handshake_timeout` 的名额。这只覆盖在监听器中等待的会话：服务端在等待连接名额之前就已接受连接，因此它此时持有的那一个会话不会再被检查，如果其客户端期间放弃，它仍会运行 `on_connected` 并占用名额直到保活过期。
- **分帧与关闭**：发送队列会合并写入，KCP 负责分段、排序与重传，两端仍需使用一致的应用层协议过滤器分帧；发送入队不代表对端业务已处理，关闭时请通过 `close_timeout` 为未确认数据留出重传时间。
- **配置与运维**：`KcpConfig` 默认值：`mtu(1400)`、`stream_mode(true)`、`window_size(32, 128)`（可用 `.fast_mode()` 开启快速重传）、`handshake_timeout(5s)`、`keep_alive(30s)`（连续 3 个保活周期未收到对端包即断开，默认共 90 秒）、`max_pending_connections(64)`（同时限制未应答的 Hello、待重发的探测与正在检查的等待会话）。`start()` 报告 `ListenAddr::Other("kcp://...")`；繁忙的路由可能在 KCP 确认前丢弃数据报（由 KCP 重传），收包连续错误时退避至最长 100 ms，但不影响已有会话。对先前发送的 ICMP 错误报告不退避（Windows 向已离线的客户端发送探测后，收包会返回这类报告），除非连续收到 1,024 个而期间没有数据报。`stop_accepting()` 后已有会话继续收发直至结束。来自端口 0 或未指定、组播、广播地址的数据报会被丢弃，无法发往某个对端的握手应答也不影响接受其他连接。

### QUIC

服务端开启 `quic` feature（客户端再开启 `client` feature 以使用 `QuicConnector` 与 `QuicConnection`），即可在 UDP 上获得基于 TLS 1.3 的多路复用字节流。`prelude` 导出 `QuicServerBuilderExt`（通过 `.listen_quic(...)` 注册 `QuicListenerFactory`）；`supersocket-quic` 内置 `quinn` 与 `rustls`，不依赖 `tls` feature。`start()` 报告 `ListenAddr::Other("quic://...")`；如需在启动前获取 `local_addr()`，可把预绑定的 `QuicListener`（`bind` / `from_socket` / `from_std_socket`）传给 `.listener(...)`。QUIC 使用 UDP，可与 TCP 共用端口号：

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

- **流与会话映射**：客户端发起的每条 QUIC 双向流都会成为一个独立 `Session`。按 RFC 9000 规范，客户端在该流上发出首批字节（或 `FIN`）后服务端才会感知到新流；两端仍需使用一致的应用层分帧规则。
- **准入与缓冲上限**：`QuicServerConfig` 通过 `max_concurrent_handshakes`（默认 `256`）、`max_concurrent_connections`（默认不限）和 `max_pending_streams`（默认 `128`）限制准入。进行中的握手或已占用的连接名额达到各自上限的一半（向上取整）后，不带地址验证令牌的 Initial 包会收到 QUIC Retry 包（quinn 客户端会自动应答），因此伪造源地址的 Initial 包最多占用一半握手名额和一半连接名额（均向上取整）。`max_concurrent_connections` 从连接开始握手一直计数到连接关闭，也包括从不打开流、因而不产生会话、`ServerOptions::max_connections` 无从计数的连接。连接名额用掉一半后，新连接要为 Retry 多花一个往返，除非客户端出示服务端在之前的连接上发给它的令牌；`QuicConnector`（及其克隆）会复用同一个 `quinn::ClientConfig`，因此在自身各次连接之间保留这类令牌，而不同的 `QuicConnector` 实例之间只有在使用 `QuicClientConfig::with_quinn` 配置时才会共享令牌。`max_pending_streams` 积压已满时，已关闭连接上的流最多再等 `handshake_timeout`，这段时间里该连接仍计入 `max_concurrent_connections`；仍没有空位就连同其上已发送的数据一并丢弃。两端的 `receive_window`（默认 `10_000_000` 字节）限制对端在一条连接上可发送、尚未被读取的字节数，仍在等待接入的流上的字节也计算在内；quinn 的流窗口另外限制每条流最多 1.25 MB。两端均不接受 QUIC DATAGRAM 帧，客户端也不允许服务端打开任何流。
- **单流与多路复用**：把 `QuicConnector::new(config)` 传给 `EasyClient::builder(...).transport(...)` 可一步建连并打开一条双向流（按 IP 拨号时用 `.server_name(...)` 指定校验域名，用 `.local_addr(...)` 指定本地绑定地址）。调用 `connect_connection(target)` 则返回可克隆的 `QuicConnection`（同样实现了 `Connector`），允许多个 `EasyClient` 在同一条 QUIC 连接和 TLS 1.3 会话上复用各自双向流，消除跨流队头阻塞；此时 `.connect(...)` 中的目标地址参数会被已有连接忽略。
- **TLS 1.3、配置与元数据**：所有连接默认使用 TLS 1.3（`quinn` + `rustls` + `ring`）。`QuicServerConfig` 支持 `new(cert, key)`、`from_der`、`with_rustls`、`with_quinn`，以及 `.client_ca(path)` 和 `.client_auth_optional(bool)` 双向认证；`QuicClientConfig` 支持 `new()`（Mozilla 根证书）、`with_root_certificates`、`from_pem_ca`、`from_der_ca`、`with_rustls` 和 `with_quinn`。两端默认参数：`handshake_timeout(10s)`、`max_idle_timeout(Some(30s))`、`keep_alive_interval(None)`、`receive_window(10_000_000)`；`max_concurrent_bidi_streams` 服务端默认 `100`，客户端默认 `0`。服务端的 `handshake_timeout` 还决定已关闭连接上的流最多等待积压空位多久，见上文。使用 `with_quinn` 直接传入原生配置时，不可再叠加 ALPN、客户端证书或传输参数 setter，原生配置沿用自己的 `TransportConfig`：quinn 的默认值会接受 DATAGRAM 帧和无人读取的流（单向流，在客户端上还包括双向流），连接级接收窗口也没有上限，请在其中自行设置；上述监听器限制（包括 Retry）仍然生效。会话的 `session.is_secure()` 返回 `true`，引入 `QuicInfoExt` 后可通过 `session.quic_info()` / `connection_info.quic_info()` 读取 `connection_id()`、`stream_id()`、`alpn_protocol()`、`server_name()` 与 `peer_certificates()`。
- **优雅关闭与排空**：正常关闭会话或客户端时会发送流 `FIN`，并在 `close_timeout` 内等待对端确认末尾数据；异常中止或超时时发送 `RESET_STREAM`。调用 `stop_accepting()` 后不再接受新握手或新流，已建立的流会话继续运行。

## 应用层协议

### WebSocket

#### 服务端基础与握手校验

启用 `websocket` feature。WebSocket 服务端建在同一个核心上：初始过滤器解析 HTTP 升级请求并切换到帧过滤器，握手完成后会话才进入会话容器并触发 `on_connected`，广播不会发往仍在升级中的连接。给监听器配置 TLS 即可提供 `wss://`：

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

#### 心跳保活、限制与关闭

欢迎消息请在 `on_connected` 中发送；握手校验阶段尚未完成升级，发送会返回 `NotConnected`。`session.close(CloseCode::NORMAL, "bye")` 是同步方法，会入队关闭帧发起关闭握手、在 `options().close_timeout` 后触发兜底关闭，并唤醒等待 `closed()` 的任务；服务端整体关闭时会向每个客户端发送 `1001`（going away）。

`max_package_length` 同时限制单帧长度与分片拼接后的完整消息长度。`ping_interval` 定时向各客户端发送 ping，`pong_timeout` 关闭持续无回应的连接；两者均要求正时长，只设置 `pong_timeout` 时默认心跳间隔为其一半，若计算结果归零或超出时钟范围，`build()` 会返回错误：

```rust
WebSocketServer::builder()
    .ping_interval(Duration::from_secs(30))
    .pong_timeout(Duration::from_secs(90))
```

#### 命令与子协议

文本消息支持按第一个词作为 key 分发给 `WebSocketCommand`（开启 `json` feature 后支持 `JsonWebSocketCommand`，对应 SuperSocket WebSocket 的 `UseCommand`），单条命令可通过 `commands.add_filtered(command, filter)` 挂载过滤器；开启 `command-discovery` feature 后支持 `#[command(websocket)]` / `#[command(websocket, json)]` 配合 `commands.discover()` 与 `commands.discover_group(...)`。不同子协议也可注册各自的消息处理器或命令集（对应 `UseWebSocketMessageHandler`），按服务端注册顺序，第一个客户端也支持的子协议会被选中：

```rust
WebSocketServer::builder()
    .commands(|commands| {
        commands.add(Add);        // `WebSocketCommand<CommandPackage>`："ADD 1 2" -> "3"
        commands.add(Json(Join)); // `json` feature：`JsonWebSocketCommand`，处理 "JOIN {\"room\": \"lobby\"}"
    })
    .subprotocol("chat", |chat| chat.on_message(broadcast))
    .subprotocol("calc", |calc| calc.commands(|commands| { commands.add(Add); }))
```

#### 分片发送与消息压缩

流式产出或体积较大的消息可以分片发送（服务端 `WebSocketSession` 与客户端 `WebSocketClient` / `WebSocketSender` 均支持 `send_fragmented`）。分片发送期间其他数据消息会等待其结束，但 ping、pong 与关闭控制帧仍可立即插入发送：

```rust
let mut message = session.send_fragmented(MessageKind::Binary).await?;
for chunk in chunks {
    message.write(&chunk).await?;
}
message.finish(b"").await?;
```

启用 `deflate` feature 后，通过 `.compression(CompressionOptions::default())` 在服务端与（配合 `client` feature 的）客户端开启 RFC 7692 `permessage-deflate` 逐消息压缩。默认 `level = 6`、`threshold = 1 KiB`，且默认双方均开启 `no_context_takeover`（不在消息间保留压缩窗口），因此空闲连接不占压缩状态，压缩器从池中按需借还。短于 `threshold` 或压缩后未变小的消息会原样发送；逐块写入的 `send_fragmented` 发送未压缩帧；`max_package_length` 对解压后的完整消息同样生效。

#### WebSocket 客户端

同时启用 `websocket` 与 `client` feature（连接 `wss://` 还需启用 `tls` feature）即可使用 `WebSocketClient`。它复用 `EasyClient` 的连接器体系：

```rust
let mut client = WebSocketClient::connect("wss://example.com/chat").await?;
client.send_text("hello").await?;
let reply = client.receive().await?; // Some(Message)，连接关闭后返回 None
client.close(CloseCode::NORMAL, "done").await?;
```

需要精细配置时使用 `WebSocketClient::builder(url)`：`WebSocketClientBuilder` 还支持 `.proxy(...)`（搭配 `proxy` feature 的内置代理或任意 `Connector`）、`.tls(...)`（`tls` feature）、`.compression(...)`（`deflate` feature）、`.subprotocols(...)` 与 `.header(...)`。连接建立后，可通过 `client.sender()` 获取可克隆的 `WebSocketSender`，以便在其他任务中并发发送（例如同时在后台循环调用 `client.receive()`）。

#### 自定义扩展、已升级连接与独立编解码器

- **自定义扩展**：调用 `.extension(factory)` 注册 `WebSocketExtensionFactory`，在每次握手时动态协商扩展；同一条连接上的扩展不能占用相同的 `RsvBits`（`RSV1` / `RSV2` / `RSV3`）。
- **接管已升级连接**：若上游 HTTP 服务已完成 `101 Switching Protocols` 升级，可用 `server.serve_upgraded(stream, connection, upgrade)` 直接接入，通过 `WebSocketUpgrade::server().buffered(tail)` 传入预读帧字节及协商好的子协议、压缩或扩展。即使没有预读数据，会话也会立即触发连接回调，且保留调用方设置的 `transport_key`。
- **独立编解码器与流**：单独使用帧编解码时，按角色创建 `WebSocketUpgrade::server()` 或 `WebSocketUpgrade::client()`，按协商顺序配置 `extension` 和 `compression`，再调用 `build_codec()`（获得 `WebSocketCodec`）或 `into_stream(io)`（获得 `WebSocketStream`）。由于自定义扩展需要看到整条消息，启用自定义扩展时应使用 `encode_fragmented` 或 `WebSocketStream::send_fragmented` 发送分片，此时 `WebSocketSession::send_fragmented` 的逐块写入会返回 `Unsupported`。
- **底层构建扩展**：`WebSocketBuilder` 同样支持 `listener_factory`、`configure_listeners`（在构建时作用于最终监听列表）、`connection_factory`、`session_store` 与 `package_handling_scheduler`（调度器仅接收完整的文本和二进制消息，可通过 `task.package().message()` 读取内容，握手、控制帧和未拼接完的分片由协议层直接处理）。

### HTTP/1.1 与 Server-Sent Events

#### 请求与响应基础

开启 `http` feature 后，`HttpFilter` 将连接切分为带正文的 `HttpRequest`（支持 keep-alive 与分块正文，对应 SuperSocket `SuperSocket.Http`）。可通过 `HttpOptions { max_head_size }` 调整请求头上限（默认 `16 KiB`），正文计入服务端的 `max_package_length`。这是一个面向与自定义协议共存的健康检查、管理接口和推送流的轻量 HTTP 实现，并非完整 Web 框架：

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

#### 响应语义与 RFC 9112 规则

- **连接复用**：`session.respond(&request, response)` 仅在请求和响应双方都允许时保持 keep-alive；需要主动关闭连接时调用 `response.keep_alive(false)`。
- **定长响应与响应头**：普通定长响应始终按实际正文长度和最终连接复用决策写出 `Content-Length` 与 `Connection`，即使手动填写了冲突头字段也会被修正。
- **`Content-Type` 覆盖**：重复设置 `Content-Type` 时仅保留最后一个值；SSE 响应始终确保使用 `text/event-stream`。
- **无正文响应**：对 `HEAD` 请求，`respond` 会自动省略正文；`1xx` 与 `204 No Content` 响应即使显式设置了正文、`Content-Length` 或 `Transfer-Encoding`，编码器也会全部省略；`304 Not Modified` 可保留显式 `Content-Length` 但不发送正文。
- **RFC 9112 严格定界**：正文定界存在歧义的请求（例如同时携带 `Transfer-Encoding` 与 `Content-Length`、传输编码未以 `chunked` 结尾或存在冲突的多个 `Content-Length`）会被直接按协议错误拒绝。

#### 流式响应

需要持续写出关闭定界（close-delimited）的任意字节流时，在握手完成后调用 `session.respond_stream(&request, response).await?`（或 `start_stream(response)`）获得可克隆的 `HttpStreamWriter`。它支持 `write`、`try_write`、`write_with`、`try_write_with` 与 `end()`，对 `HEAD` 请求自动忽略正文写入。进入流式响应后，该连接会永久停止分发后续 HTTP 请求；调用 `end()` 或**释放最后一个 `HttpStreamWriter` 克隆时都会自动关闭连接**。

#### Server-Sent Events（SSE）

调用 `session.start_sse(options)` 或 `session.start_sse_with(response, options)` 可直接启动 SSE 推送并获得可克隆的 `SseWriter`；若需要在发送响应头之前先构造写入器，可先调用 `session.sse_writer(options)`，再调用 `start()` 或 `start_with(response)`。

- `SseOptions` 支持附加响应头、客户端重连间隔 `retry` 以及空闲心跳 `keep_alive`（仅在间隔内没有发送其他数据时发送注释心跳；间隔设为 `Duration::ZERO` 时禁用心跳）；`SseEvent` 支持 `data`、`event`、`id` 与 `retry` 字段。
- 必须在握手完成后才能启动 SSE；启动后该连接停止分发后续 HTTP 请求，仅持续发送事件并监听断开。请使用默认的串行包处理，避免管线化请求提前进入处理器。
- **与 `HttpStreamWriter` 不同，丢弃 `SseWriter` 不会关闭会话**——需要主动结束 SSE 连接时请显式调用 `events.close()`。

## 客户端

### EasyClient

开启 `client` feature。`EasyClient` 复用服务端的协议过滤器与发送队列，默认使用拉取（pull）模式接收数据包：

```rust
let mut client = EasyClient::builder(LineFilter::default)
    .connect("127.0.0.1:4040")
    .await?;
client.send("hello\r\n").await?;
let reply = client.receive().await?; // Some(TextPackage)，连接关闭后返回 None
```

也可以切换到后台回调（push）模式，由返回的 `ClientSender` 句柄继续发送和关闭：

```rust
let sender = client.start_receive(async |sender, package| {
    let _ = sender.send(format!("got {}\r\n", package.text)).await;
});
sender.close().await; // 先把队列里的数据发完，最多等 close_timeout
```

只发起关闭而不立即等待时，调用 `sender.start_close()`，稍后用 `sender.closed().await` 等待完成；丢弃最后一个发送句柄也会触发关闭流程。队列接收数据时底层写入可能尚未完成，待 `sender.closed().await` 返回后，可通过 `sender.close_reason()` 区分具体的 `ClientCloseReason`（`LocalClosed`、`Eof`、`ReadError`、`WriteError`、`SendTimeout`、`CloseTimeout`、`ProtocolError`、`PackageTooLarge`、`Panicked`）。

直接编码与类型化发送：

- `ClientSender` 提供 `try_send`、`send_with`、`try_send_with`、`send_last`（作为最后一条数据立即入队并拒绝后续发送，如 WebSocket 关闭帧）以及 `supersocket::send_fmt!` 宏。编码器回调内可以调用 `is_closed()` 和 `start_close()`，并在编码成功后排空数据；由于编码器执行时持有队列锁，请避免在其中嵌套发送。
- `client.typed_sender(encoder)` 与 `client.typed_sender_shared(encoder)` 将 `PackageEncoder<T>` 绑定为可克隆的 `TypedClientSender<T>`，出站包类型可以与入站类型不同。

`ClientOptions` 默认值：`max_package_length = 1 MiB`、`receive_buffer_size = 4 KiB`（客户端设为 `0` 时自动使用默认的 4 KiB）、`send_buffer_limit = 64 KiB`、`connect_timeout = 10s`、`close_timeout = 5s`、`send_timeout = None`。

### 连接器链、代理与自定义传输层

连接通过一串 `Connector` 建立（对应 SuperSocket `IConnector`）：第一个负责打开底层连接，后续依次在外层包装。组合代理与 TLS 示例：

```rust
EasyClient::builder(LineFilter::default)
    .proxy(Socks5Connector::new("127.0.0.1:1080")?.credentials("user", "secret")) // 需要 `proxy` feature
    .tls(TlsConnector::new()) // 需要 `tls` feature，默认用 Mozilla 根证书校验
    .connect("example.com:443")
    .await?;
```

`HttpConnector`（HTTP CONNECT）和 `Socks4Connector`（主机名自动使用 SOCKS4a）用法相同；任何实现了 `Connector` 的包装层（如 `gzip` feature 下的 `GzipConnector`）均可通过 `.connector(...)` 按顺序追加。

用 `.transport(opener)` 可替换默认的 TCP 连接器（例如 `KcpConnector` 或 `QuicConnector`），`.connector(...)` 注册的包装层仍按顺序执行。同时设置 `.transport(...)` 和 `.proxy(...)` 会在拨号前返回 `InvalidInput`；构建器上的 `local_addr` 和 `no_delay` 仅作用于默认 TCP，自定义传输或代理的套接字选项需由对应连接器自行配置。

`ConnectorChain` 把一串连接器组合成单个 `Connector`（对应 SuperSocket 的 `ConnectorBase` / `NextConnector` / `BuildConnectors`），例如 `ConnectorChain::new(TcpConnector::new()).then(TlsConnector::new())` 可用于连接 HTTPS 代理。

代理连接器架构参照 `SuperSocket.Client.Proxy`。自定义代理可实现 `ProxyConnector`（对应 `ProxyConnectorBase`）：先用 `validate_target` 校验目标、用 `create_default_connector`（默认 `TcpConnector`）连接代理，再在 `connect_proxy` 中借助 `ProxyConnection` 完成握手——通过 `send` 发送请求，用 `PipelineFilter`（含 `next_filter` 多步切换）和 `receive_step` / `receive` 读取回复，最后调用 `detach()` 交出连接（内部基于 `supersocket::connection` 的 `PackageReader::into_parts()` 与 `Rewind`，完整保留代理在最后回复后已提前发来的目标数据）。`EasyClient` 本身不暴露 `detach()` 方法；若客户端在代理握手之外也需要连接移交，可直接使用[外部连接接入与协议移交](#外部连接接入与协议移交)中介绍的 `supersocket::connection` 移交原语。

`ClientBuilder` 可长期保留并克隆，用于断线重连或连接池；每次建连都会重新创建协议过滤器。

### UDP 客户端

普通 UDP 客户端仅需开启 `client` feature（服务端 UDP 监听器由独立的 `udp` feature 控制）。下面的示例使用 `DatagramFilter` 按原样保留每个数据报（包括 0 字节数据报），等待回复时由应用自行加超时：

```rust
use supersocket::client::{DatagramFilter, UdpClient};

let mut client = UdpClient::builder(DatagramFilter::default)
    .connect("127.0.0.1:4040")
    .await?;
client.send(b"hello").await?;
let reply = tokio::time::timeout(std::time::Duration::from_secs(2), client.receive()).await??;
```

`UdpClient` 每次发送严格对应单个 UDP 数据报、不做合并，超限直接失败；`UdpClientOptions` 默认 `max_datagram_size = 65_535`、`max_send_size = 65_535`、`connect_timeout = 10s`、`send_timeout = None`。关闭调用同步的 `client.close()`，同样支持通过 `PackageEncoder` 绑定 `typed_sender` / `typed_sender_shared`（`TypedUdpClientSender<T>`）。

## 配置与多实例托管

### 加载 ServerOptions

开启 `config` feature 后，`ServerOptions::load` 可读取 TOML 或 JSON 配置文件。所有字段均有默认值，解析采用宽松模式（数字可写成字符串，时长支持 `"30s"`、`"5m"` 或纯秒数），并可用 `SUPERSOCKET__*` 环境变量覆盖文件中的值：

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

完整示例配置和代码见 [`crates/supersocket/examples/supersocket.toml`](crates/supersocket/examples/supersocket.toml) 与 [`crates/supersocket/examples/config_server.rs`](crates/supersocket/examples/config_server.rs)。

### 多实例启动与托管

开启 `config` feature 后，调用 `Bootstrap::load_default()?` 读取当前工作目录下的 [`servers.json`](servers.json)，或调用 `Bootstrap::load("conf/servers.json")?` / `Bootstrap::load("servers.toml")?` 指定路径。下面的 JSON 和 [`servers.toml`](servers.toml) 都让两个实例复用程序注册的 `echo` 工厂，各自拥有独立的端口、配置和会话：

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

// 启动回调已执行完毕，主程序可以继续做其他工作。
if let Some(first) = host.get("first") {
    println!("{} {:?} sessions={}", first.status(), first.addresses(), first.session_count());
}

let signal = shutdown_signal().await;
host.shutdown().await;
signal?;
```

每项配置都需指定唯一的 `name` 和已注册的 `server_type`，其余字段沿用 `ServerOptions`；文件中的选项会替换构建器上设置的选项（包括 TCP 和 Unix 监听地址）。TOML 使用同样的 `servers` 数组，也可以通过 `SUPERSOCKET__SERVERS__0__LISTENERS__0__ADDRESS=127.0.0.1:5050` 按索引覆盖字段。启动时所有实例会先全部构建，再按顺序启动；若任一实例启动失败，已启动的实例会在返回错误前自动关闭。

服务运行期间请保留 `host`（`ServerHost`）。可通过 `host.servers()` 枚举实例，或通过 `host.get(name)` 按名称获取；单个实例和整个 `host` 均支持 `stop_accepting()`（保留现有会话）与 `shutdown().await`（等待关闭完成）。调用 `first.as_server::<TextPackage, ()>()` 可取回具体类型的 `Server` 引用，通过 `server.info().sessions()` 访问会话、主动发包或关闭连接；类型不匹配时返回 `None`。

### 热重载与持久化运行时变更

`ServerHost` 默认每秒检查一次配置文件变化，TOML 与 JSON 均支持热重载，启动时捕获的环境变量覆盖会在每次读取时重新应用。可用 `.reload_interval(Duration::from_secs(5))` 调整轮询间隔，或设为 `Duration::ZERO` 仅保留手动重载。直接编辑 `servers` 数组即可增删改实例，写入 `servers = []` 或 `{"servers":[]}` 会关闭全部实例并继续监听文件。

- 文件重载按 `name` 匹配实例。修改同名服务后，已有连接会在线应用新的运行时设置，无需断线重连；旧实例停止接受新连接，待最后一条连接结束后自动关闭。仅调整数组顺序不会替换实例。
- 在文件中删除服务会关闭其所有连接；直接改名会被视为删除旧服务并新增服务。需要保留连接并改名时，请使用 `host.update`。
- 新旧实例共享同一份 `max_connections` 额度。调低上限不会踢掉已有客户端；连接数回落到新上限以下后，等待名额的连接才会继续接入。
- 新服务全部就绪后才开始接管流量，启动回调应避免等待新监听端口响应。若文件格式无效、服务类型未注册或端口冲突，原服务保持运行；修正文件即可自动恢复，也可调用 `host.reload().await?` 重试。
- 固定 TCP 地址与 Unix 路径可直接移交给新实例；若需修改同一监听地址的 `backlog`、`reuse_port` 或 TCP 套接字缓冲区大小，不能原地接管，必须先释放该地址再重新绑定（否则热重载会返回配置错误并保留原实例）。端口设为 `0` 时，替换实例会重新分配临时端口。

运行时调用 `host.add`、`host.update` 和 `host.remove` 成功返回时，变更已按原格式原子写回启动时加载的文件（在同目录写入临时文件后替换，需具备文件和目录写权限），重启后依然生效。启动或写盘失败时原服务保持不变；环境变量覆盖值不会写回文件，保存 TOML 时保留注释与排版，保存 JSON 时会重新格式化。请在原 Tokio 运行时调用这些操作，且同一配置文件应由单个进程写入；若检测到外部改动，请先调用 `host.reload().await?` 同步有效配置后再试。与环境变量覆盖冲突、或删除会导致按索引设置的环境变量偏移到其他服务时，操作会被拒绝；并发修改返回 `BootstrapError::Busy` 时可在本次操作完成后重试。调用 `host.stop_accepting()` 或 `host.shutdown().await` 会停止文件监听并禁止后续更新。

`host.update` 按当前名称查找实例，把生效配置的副本交给闭包，可在一次调用里修改多个选项、通过 `config.options.name` 重命名或通过 `config.server_type` 切换已注册的服务类型。更新不会等待旧连接断开；配置未变化时直接返回原句柄并跳过写盘：

```rust
let first = host.update("first", |config| {
    config.options.max_connections = Some(200);
    config.options.max_package_length = 8192;
    config.options.idle_session_timeout = Some(std::time::Duration::from_secs(300));
}).await?;
assert_eq!(first.options().max_connections, Some(200));
```

会话回调里调用 `session.server().current_options()` 可取得最近一次成功生效的配置快照（需最新值时再次调用），而 `session.server().options()` 仍返回创建该实例时的初始配置：

| 设置 | 对已有连接的影响 |
|---|---|
| `max_package_length`、`receive_buffer_size` | 新的读取设置用于后续读取。调小包长上限时，已开始解码的包可按原上限完成，从下一个包开始使用新上限。 |
| `package_handling`、`package_handling_timeout` | 新分发的包使用新策略。已开始的处理任务保留原期限。切换为串行时先等并发任务结束。 |
| `idle_session_timeout`、`clear_idle_session_interval` | 可以在线启用、调整或取消空闲检查，空闲时长仍从最后一次收发计算。 |
| `send_buffer_limit`、`send_timeout` | 排队发送和正在等待的写入也使用新限制。修改超时不会重发已写出的数据或重新开始计时。 |
| `close_timeout` | 下次开始关闭会话时使用新期限。 |
| 监听地址、套接字设置、TLS、握手超时、服务类型 | 只影响新连接。已有连接保留原来的传输、协议和处理函数。 |

更新本身不会主动断线；若客户端触发了新的包长上限或超时规则，服务端会按新规则处理并可能关闭该连接。

`host.get(name)` 返回当前实例句柄：`first.session_count()` 汇总新旧实例的在线会话数，`first.as_server::<TextPackage, ()>()` 访问当前实例，`first.draining()` 列出仍在排空旧连接或执行关闭回调的历史实例。如需立即停用旧协议或旧安全配置，可逐个对排空中的旧实例调用 `shutdown().await`；对当前实例调用 `shutdown().await` 或删除该服务会关闭其新旧全部连接。请在独立管理任务中执行停机操作，避免会话回调等待自身退出。

运行时动态添加、删除与手动重载示例：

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

在仓库根目录运行交互式[控制台示例](crates/supersocket/examples/bootstrap.rs)：

```sh
cargo run --example bootstrap --features config
cargo run --example bootstrap --features config -- servers.toml
```

客户端连上 `4040` 后，可在服务端依次输入 `status`、`send "first" hello`、`drain first`、`stop first`（此时 `4041` 仍可连接），输入 `quit` 关闭全部实例。用 `add "third" 127.0.0.1:4042` 和 `remove third` 动态增删并持久化，用 `reload` 立即重载；也可逐行修改监听地址、包长上限、连接上限并重命名：

```text
update "first" address 127.0.0.1:5050
update "first" max_package_length 8192
update "first" max_connections 200
update "first" max_connections none
update "first" name primary
```

`send "primary" hello` 会同时推送给改名前后连上的客户端；`drain`、`stop` 与 `quit` 仅改变运行状态，不会删除配置文件中的定义。

## 性能与调优

在 Linux 下的 Ryzen 9 9950X 上做回显压测，服务端和压测客户端各绑 4 个物理核（8 个线程），supersocket-rs 与 .NET 11 RC2 上开启 runtime async 和服务器 GC 的 SuperSocket 同机、同时段各跑 3 轮，结果均值如下：

| 场景 | supersocket-rs | SuperSocket（.NET 11） |
|---|---|---|
| 1 个连接，一问一答 | 21.7 万/秒，p99 5 µs | 11.4 万/秒，p99 49 µs |
| 100 连接，一问一答 | 194 万/秒，p99 92 µs | 153 万/秒，p99 187 µs |
| 1000 连接 | 257 万/秒，p99 0.76 ms | 153 万/秒，p99 1.26 ms |
| 每个连接连发 16 个请求 | 1310 万/秒 | 1060 万/秒 |
| 每 CPU 秒处理的请求数（100 连接） | 30.6 万 | 20.6 万 |
| 压测期间的内存 | 24–30 MB | 112–264 MB |
| 1 万个空闲连接的内存 | 31 MB | 185 MB |

空闲会话不保留读写缓冲区，因此每条空闲连接仅占约 2.8 KB。回显只衡量框架本身开销，实际业务的大部分时间花在应用逻辑中。压测工具与复现步骤见 [`tools/bench`](tools/bench)。

延伸压测报告：

- [Rust / C# 完整链路对比报告](tools/bench/results/2026-11-01-macos-arm64/report.md)：覆盖自定义 Session、连接中间件、命令分发与前后过滤器的完整链路，附原始逐轮数据和复现脚本。该测试在 macOS / Apple M5 Max 上运行，与上述 Linux 回显测试环境不同，不能直接跨环境计算差值。
- [Rust 热路径优化报告](tools/bench/results/2026-11-01-rust-optimizations/report.md)：记录命令解析去中间分配与分段回包等热路径优化的配对实测、空闲内存校验与复现脚本。

**数千高活跃连接下的尾延迟调优**

连接数上千且全部高度活跃时，Tokio 默认多线程运行时会让一部分请求等待数毫秒，导致 p99 明显高于中位数。原因在于忙碌的 worker 每次 I/O 轮询最多取出 1024 个就绪事件，唤醒的任务迅速塞满仅 256 槽位的本地队列并溢出到全局队列，在那里排在数千任务之后，而新唤醒的任务不断优先执行。服务端使用 6 个核时，默认运行时的 p99 在 1000 连接下优于 .NET SuperSocket，1500–3000 连接大致持平，5000 与 10000 连接时落后 10–22%，吞吐则是其 1.7–2.3 倍。

有两种方式能让等待分布变均匀，各自存在取舍：

- **每核单线程运行时 + `SO_REUSEPORT`**：在每个核心上各自启动一个单线程运行时和一个服务端，通过 `ListenOptions::reuse_port` 共用端口。各连接数下的 p99 均为 .NET 的 1/2.2 到 1/2.8，代价是每个服务端实例只能看到本核上的会话。
- **收紧忙碌 worker 的单次 I/O 事件批大小**（需 Tokio 1.54+）：使用 `max_io_events_per_tick(256)` 和 `max_io_events_per_busy_tick(61)` 构建运行时。各连接数下的 p99 均为 .NET 的 1/1.9 到 1/2.5，应用代码无需改动，吞吐比默认低 8–32%。

[独立工作线程池](#独立工作线程池)同样让每个线程各有一个单线程运行时，但只用一个服务端和一个会话容器，不必按核拆分。在 1000、5000、10000 连接下实测，它的表现与每核单线程运行时相当：p99 相差约 5% 以内，吞吐相差不超过 1.4%，即 p99 为 .NET 的 1/2.1 到 1/2.7，吞吐为其 1.7–2.0 倍。与默认运行时相比，p99 为其 1/1.6 到 1/3.1；代价是中位数升高，因为每条连接都要轮到自己才被处理（5000 连接时 4.0 ms，默认运行时 0.8 ms），吞吐在 5000 连接时低 5%，10000 连接时低 26%。在 5000 连接的混合负载中，发给其他会话的消息 p99 为默认运行时的 1/3.0，广播 p99 为其 1/2.4。

不要为此设置 `global_queue_interval(1)`：它的分位数看似更好，但会导致一部分连接饥饿数秒。完整原因、数据对比与复现方法见 [`tools/bench`](tools/bench/README.md#tail-latency-with-thousands-of-connections)。

### 独立工作线程池

服务端满载、活跃连接上千时，如果想避开 Tokio 多线程运行时的全局队列，又不愿按 `reuse_port` 拆成多个互不相通的服务端，可以创建 `WorkerPool` 并通过 `ServerBuilder::worker_pool` 交给服务端。线程池里的每个工作线程独占一个操作系统线程和一个 `current_thread` 运行时（线程名默认为 `supersocket-worker-<index>`，可用 `WorkerPool::builder().thread_name(...)` 修改），整个应用仍只有一个服务端和一个会话容器。不设置 `worker_pool` 时，监听器接受的连接跑在调用 `Server::start` 的运行时上，通过 `Server::serve_connection` 交入的连接跑在交入它的运行时上。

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

设置 `worker_pool(pool)` 之后：

- **连接归属**：由 `ServerOptions` 里的监听器接受的连接（TCP 和 Unix 套接字，包括 TLS、PROXY protocol 头、流包装层和连接工厂）依次轮流分给各个工作线程。连接的任务和套接字 I/O 在整个会话期间都留在那个工作线程上。
- **其他传输和交入的连接**：来自自定义 `Listener` 和监听器工厂的连接（UDP、KCP、QUIC 以及自定义传输），以及通过 `Server::serve_connection` / `Server::serve_connection_with_handshake` 交入的连接，仍然跑在调用 `Server::start` 的运行时上。
- **回调在哪里运行**：accept 循环、中间件的 `start` 和 `shutdown`、`on_started` 与 `on_shutdown` 回调以及空闲会话扫描，都在调用 `Server::start` 的运行时上；中间件的 `register_session` 和 `unregister_session`、`SessionState` 钩子、`on_connected`、`on_closed` 以及包和命令的处理器，在连接所在的运行时上。
- **全服共享的状态**：会话容器、`max_connections`、会话 ID 和停机仍然是每个服务端一份，跨所有工作线程生效，所以广播以及按 ID 或业务键查找都能覆盖全部会话。
- **线程池的存活期与共享**：线程池已经关闭或已经失败时，`Server::start` 返回 `Error::WorkerPool`。已启动的服务端在停机完全结束之前一直保持线程池存活，并且绝不替调用方关闭它；多个服务端可以克隆同一个 `WorkerPool` 共用。工作线程上的连接通过 `Session::detach` 被接管后，在被丢弃之前同样保持线程池存活。请先关闭所有使用该线程池的服务端，再调用 `pool.shutdown().await`（或 `pool.close()`）。
- **启动服务端的运行时**：调用 `Server::start` 的运行时负责 accept 循环和停机收尾，所以必须比服务端活得久。服务端还在运行时它就被销毁的话，服务端会关闭自己的会话，中间件的 `shutdown` 和 `on_shutdown` 可能不会执行。
- **工作线程异常退出**：任何一个工作线程意外退出，线程池就标记为失败（`is_failed()` / `failed().await`），所有使用它的服务端随之关闭。原先跑在该线程上的会话会从容器里移除，但它们的任务是被直接丢弃而不是正常结束的，所以不会为它们调用 `unregister_session`、`SessionState::on_closed` 和 `on_closed`。
- **对处理器的影响**：
  - 阻塞操作或重 CPU 计算会卡住同一工作线程上的其他所有连接，因为没有别的线程接手；请把阻塞逻辑移出去（例如用 `tokio::task::spawn_blocking`）。
  - 在工作线程上调用 `tokio::task::block_in_place` 会 panic：`current_thread` 运行时不支持它。
  - 在处理器里用 `tokio::spawn` 启动的任务跑在同一个工作线程上，线程池的线程停止时它会被直接丢弃。
  - 连接不会在工作线程之间迁移，负载不均时会一直不均。
  - 向另一个工作线程上的会话发消息，要付出一次跨线程唤醒，被唤醒的会话还要在那个工作线程的全局队列里排队。忙碌的工作线程每执行 8 个任务检查一次这个队列（Tokio 的 `current_thread` 运行时默认是 31 个），所以一次广播不会让其他工作线程上的会话等太久。
  - 线程池的线程是在调用方自身运行时的线程之外另开的。

## 路线图

- 跑一遍 Autobahn 测试套件

## 许可证

[Apache License 2.0](LICENSE)。supersocket-rs 是参照 Kerry Jiang 等人的 [SuperSocket](https://github.com/kerryjiang/SuperSocket) 架构独立实现的项目，详见 [NOTICE](NOTICE) 和 [CHANGELOG.md](CHANGELOG.md)。
