//! Reliable, ordered KCP byte streams over UDP for SuperSocket.
//!
//! Use [`KcpServerBuilderExt::listen_kcp`] to bind at server startup, or pass a pre-bound
//! [`KcpListener`] to [`ServerBuilder::listener`](supersocket_server::ServerBuilder::listener).
//! The `client` feature also provides `KcpConnector` for `ClientBuilder::transport`.
//!
//! Use the same framing filter at both ends. KCP segments and application packages have
//! independent boundaries.
//!
//! With [`KcpHandshake::SuperSocket`] the listener creates a session only after a KCP engine at
//! the address that sent the hello uses the assigned conversation ID, and `KcpConnector`
//! returns only once the server has accepted it. Standard KCP cannot verify source addresses.
//! Neither KCP nor the optional hello authenticates or encrypts data.

#[cfg(feature = "client")]
mod client;
mod config;
mod cookie;
mod listener;
mod packet;
mod stream;

#[cfg(feature = "client")]
pub use client::KcpConnector;
pub use config::{KcpConfig, KcpHandshake};
pub use listener::{KcpListener, KcpListenerFactory, KcpServerBuilderExt};
