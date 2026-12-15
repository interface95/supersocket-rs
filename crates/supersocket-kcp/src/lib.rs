//! Reliable, ordered KCP byte streams over UDP for SuperSocket.
//!
//! Use [`KcpServerBuilderExt::listen_kcp`] to bind at server startup, or pass a pre-bound
//! [`KcpListener`] to [`ServerBuilder::listener`](supersocket_server::ServerBuilder::listener).
//! The `client` feature also provides `KcpConnector` for `ClientBuilder::transport`.
//!
//! Use the same framing filter at both ends. KCP segments and application packages have
//! independent boundaries. Neither KCP nor the optional hello authenticates or encrypts data.

#[cfg(feature = "client")]
mod client;
mod config;
mod listener;
mod packet;
mod stream;

#[cfg(feature = "client")]
pub use client::KcpConnector;
pub use config::{KcpConfig, KcpHandshake};
pub use listener::{KcpListener, KcpListenerFactory, KcpServerBuilderExt};
