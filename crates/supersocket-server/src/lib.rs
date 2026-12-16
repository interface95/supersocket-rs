//! Server side of supersocket-rs: a socket server framework on tokio.
//!
//! A [`Server`] accepts connections, decodes each byte stream into packages with a
//! [`PipelineFilter`](supersocket_proto::PipelineFilter) and passes every package to a handler
//! together with the [`Session`] it came from. Commands dispatch packages by key, middleware sees
//! sessions come and go, and listeners can use TLS.
//!
//! ```no_run
//! use supersocket_proto::LineFilter;
//! use supersocket_server::Server;
//!
//! # async fn run() -> Result<(), supersocket_server::Error> {
//! Server::builder(LineFilter::default)
//!     .on_package(|session, package| async move {
//!         session.send(format!("{}\r\n", package.text)).await?;
//!         Ok(())
//!     })
//!     .listen("0.0.0.0:4040")
//!     .build()?
//!     .run()
//!     .await
//! # }
//! ```

#[cfg(feature = "config")]
mod bootstrap;
mod command;
#[cfg(feature = "config")]
mod config;
mod connection;
mod connection_factory;
mod error;
mod extensions;
mod filter_factory;
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzzing;
mod handoff;
#[cfg(feature = "json")]
mod json;
mod layer;
mod lenient;
mod listener;
mod middleware;
mod options;
mod proxy_protocol;
mod scheduler;
mod server;
mod session;
#[cfg(feature = "tls")]
mod tls;
mod worker_pool;

#[cfg(feature = "config")]
pub use bootstrap::{Bootstrap, BootstrapError, HostedServer, ServerHost};
pub use command::{
    AsyncCommand, AsyncCommandExt, CommandContext, CommandContextFilter, CommandFilter, Commands,
    ContextFiltered, Filtered, FnContextFilter, KeyedPackage,
};
#[cfg(feature = "command-discovery")]
#[doc(hidden)]
pub use command::{Registration, discover_commands};
#[cfg(feature = "config")]
pub use config::{ConfigError, ServerConfig};
pub use connection_factory::{ConnectionFactory, ConnectionParts, ListenerSetup};
pub use error::{BoxError, Error, HandlerResult};
pub use extensions::Extensions;
pub use filter_factory::{FilterContext, FilterFactory};
#[cfg(feature = "json")]
#[doc(hidden)]
pub use json::decode as decode_json_body;
#[cfg(feature = "json")]
pub use json::{Json, JsonCommand};
#[cfg(feature = "gzip")]
pub use layer::GzipLayer;
pub use layer::StreamLayer;
pub use listener::{ListenAddr, Listener, ListenerFactory};
pub use middleware::Middleware;
pub use options::{ListenOptions, PackageHandling, ServerOptions, TlsOptions};
pub use proxy_protocol::{ProxyCommand, ProxyInfo};
pub use scheduler::{PackageHandlingScheduler, PackageTask};
pub use server::{
    ErrorAction, PackageError, PackageHandler, Server, ServerBuilder, ServerInfo, ServerStatus,
    shutdown_signal,
};
pub use session::{
    CloseReason, ConnectionInfo, Detached, Detaching, Session, SessionContainer, SessionState,
    SessionStatus, SessionStore,
};
pub use supersocket_connection::{BoxStream, Stream};
#[cfg(feature = "tls")]
pub use tls::TlsInfo;
#[cfg(feature = "tls")]
pub use tokio_rustls::rustls;

type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

#[doc(hidden)]
pub use handoff::WorkerHandoff;
pub use worker_pool::{WorkerPool, WorkerPoolBuilder, WorkerPoolError};
