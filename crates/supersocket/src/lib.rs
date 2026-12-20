//! A socket server framework for Rust, inspired by [SuperSocket](https://github.com/kerryjiang/SuperSocket).
//!
//! Connections are decoded into packages by pipeline filters, packages are handled per session,
//! commands dispatch packages by key, and middleware sees sessions come and go.
//!
//! ```no_run
//! use supersocket::prelude::*;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), supersocket::Error> {
//!     Server::builder(LineFilter::default)
//!         .on_package(|session, package| async move {
//!             session.send(format!("{}\r\n", package.text)).await?;
//!             Ok(())
//!         })
//!         .listen("0.0.0.0:4040")
//!         .build()?
//!         .run()
//!         .await
//! }
//! ```
//!
//! # Features
//!
//! - `tls`: TLS through rustls, for listeners and, with `client`, for the client.
//! - `config`: load [`ServerOptions`] or manage named servers with `Bootstrap`, hot reload
//!   and persistent runtime changes. The default file is `servers.json`. TOML is also supported.
//! - `client`: the TCP and UDP clients, `EasyClient` and `UdpClient`, in the `client` module.
//! - `proxy`: HTTP CONNECT, SOCKS4 and SOCKS5 proxy connectors for the client.
//! - `websocket`: the WebSocket server in the `websocket` module, and with `client` the WebSocket
//!   client.
//! - `deflate`: WebSocket per-message compression (`permessage-deflate`), with `websocket`.
//! - `gzip`: gzip compression of connections, `GzipLayer` for the server and, with `client`,
//!   `GzipConnector` for the client.
//! - `codec`: `CodecFilter`, which runs a `tokio_util::codec::Decoder` as a pipeline filter.
//! - `command-discovery`: automatic command registration with `#[command]`, `#[command_filter]` and
//!   `Commands::discover` (plus `WebSocketCommands::discover` with `websocket`).
//! - `json`: commands whose package body is JSON: `JsonCommand`, and with `websocket`
//!   `JsonWebSocketCommand`.
//! - `udp`: the UDP listener in the `udp` module, which serves datagrams as sessions.
//! - `kcp`: reliable streams over UDP in the `kcp` module, with a connector under `client`.
//! - `quic`: multiplexed QUIC streams over UDP in the `quic` module, with a connector under `client`.
//! - `http`: HTTP/1.1 in the `http` module: a request filter, responses, keep-alive and
//!   Server-Sent Events.

#[cfg(feature = "client")]
pub use supersocket_client as client;
pub use supersocket_connection as connection;
pub use supersocket_connection::send_fmt;
#[cfg(feature = "http")]
pub use supersocket_http as http;
#[cfg(feature = "kcp")]
pub use supersocket_kcp as kcp;
#[cfg(feature = "command-discovery")]
pub use supersocket_macros::{command, command_filter};
pub use supersocket_proto as proto;
#[cfg(feature = "codec")]
pub use supersocket_proto::CodecFilter;
pub use supersocket_proto::{
    BeginEndMarkFilter, BoxFilter, BoxPartReader, CommandLineFilter, CommandPackage, Decoder,
    FixedHeaderFilter, FixedHeaderProtocol, FixedSizeFilter, LineFilter, PackageEncoder,
    PackagePartReader, PackagePartsFilter, PackagePartsOptions, PackagePartsProtocol, PartContext,
    PartReaderProtocol, PartStep, PipelineFilter, PipelineFilterExt, ProtocolError,
    SwitchAfterPackage, TerminatorFilter, TextPackage, TransparentFilter, bytes,
};
#[cfg(feature = "quic")]
pub use supersocket_quic as quic;
pub use supersocket_server as server;
#[cfg(feature = "gzip")]
pub use supersocket_server::GzipLayer;
#[doc(hidden)]
pub use supersocket_server::WorkerHandoff;
pub use supersocket_server::{
    AsyncCommand, AsyncCommandExt, BoxError, BoxStream, CloseReason, CommandContext,
    CommandContextFilter, CommandFilter, Commands, ConnectionInfo, ContextFiltered, Detached,
    Detaching, Error, ErrorAction, Extensions, Filtered, FnContextFilter, HandlerResult,
    KeyedPackage, ListenAddr, ListenOptions, Listener, ListenerFactory, Middleware, PackageError,
    PackageHandler, PackageHandling, ProxyCommand, ProxyInfo, Server, ServerBuilder, ServerInfo,
    ServerOptions, ServerStatus, Session, SessionContainer, SessionState, SessionStatus, Stream,
    StreamLayer, TlsOptions, shutdown_signal,
};
#[cfg(feature = "config")]
pub use supersocket_server::{
    Bootstrap, BootstrapError, ConfigError, HostedServer, ServerConfig, ServerHost,
};
pub use supersocket_server::{
    ConnectionFactory, ConnectionParts, FilterContext, FilterFactory, ListenerSetup,
    PackageHandlingScheduler, PackageTask, SessionStore,
};
#[cfg(feature = "json")]
pub use supersocket_server::{Json, JsonCommand};
#[cfg(feature = "tls")]
pub use supersocket_server::{TlsInfo, rustls};
pub use supersocket_server::{WorkerPool, WorkerPoolBuilder, WorkerPoolError};
#[cfg(feature = "udp")]
pub use supersocket_udp as udp;
#[cfg(feature = "websocket")]
pub use supersocket_websocket as websocket;

#[cfg(feature = "command-discovery")]
#[doc(hidden)]
pub mod __private {
    pub use inventory;
    pub use supersocket_server::Registration;
}

/// The items most applications need.
pub mod prelude {
    pub use supersocket_proto::{
        CommandLineFilter, CommandPackage, LineFilter, PackageEncoder, PipelineFilter,
        ProtocolError, TextPackage,
    };
    pub use supersocket_server::{
        AsyncCommand, AsyncCommandExt, CloseReason, CommandFilter, ErrorAction, HandlerResult,
        Middleware, PackageError, Server, ServerOptions, Session, SessionState,
    };

    #[cfg(feature = "client")]
    pub use supersocket_client::{ClientSender, EasyClient};
    #[cfg(feature = "kcp")]
    pub use supersocket_kcp::KcpServerBuilderExt;
    #[cfg(feature = "command-discovery")]
    pub use supersocket_macros::{command, command_filter};
    #[cfg(feature = "quic")]
    pub use supersocket_quic::QuicServerBuilderExt;
    #[cfg(feature = "config")]
    pub use supersocket_server::{Bootstrap, ServerConfig};
    #[cfg(feature = "udp")]
    pub use supersocket_udp::UdpServerBuilderExt;
}
