use std::{future::Future, io};

use supersocket_connection::{BoxStream, Stream};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::{
    BoxFuture, ConnectionInfo,
    layer::{DynStreamLayer, StreamLayer},
};

/// Builds the reader and writer of an accepted connection after TLS and all stream layers.
///
/// Register a factory with [`ServerBuilder::connection_factory`](crate::ServerBuilder::connection_factory)
/// or override it for one listener with [`ListenerSetup::connection_factory`]. A closure returning
/// a future works too. Implement the trait directly to borrow the connection information across
/// an `await`.
///
/// ```
/// use supersocket_server::{BoxStream, ConnectionInfo, ConnectionParts, Server};
/// use supersocket_proto::LineFilter;
/// use tokio::io::BufReader;
///
/// // Buffer reads on one port only. The server still handles framing, timeouts and writes.
/// let builder = Server::builder(LineFilter::default)
///     .listen_with("127.0.0.1:4040", |listener| {
///         listener.connection_factory(|stream: BoxStream, _: &ConnectionInfo| async move {
///             let (reader, writer) = tokio::io::split(stream);
///             Ok(ConnectionParts::new(BufReader::new(reader), writer))
///         })
///     });
/// ```
pub trait ConnectionFactory: Send + Sync + 'static {
    /// Converts `stream` into connection I/O. Returning an error rejects this connection before
    /// session creation. Setup shares the handshake deadline and is cancelled on server shutdown.
    /// Keep any bytes read ahead in the returned reader.
    fn create(
        &self,
        stream: BoxStream,
        info: &ConnectionInfo,
    ) -> impl Future<Output = io::Result<ConnectionParts>> + Send;
}

impl<F, Fut> ConnectionFactory for F
where
    F: Fn(BoxStream, &ConnectionInfo) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = io::Result<ConnectionParts>> + Send,
{
    fn create(
        &self,
        stream: BoxStream,
        info: &ConnectionInfo,
    ) -> impl Future<Output = io::Result<ConnectionParts>> + Send {
        self(stream, info)
    }
}

/// Independent I/O halves supplied by a [`ConnectionFactory`].
pub struct ConnectionParts {
    pub(crate) reader: Box<dyn AsyncRead + Send + Unpin>,
    pub(crate) writer: Box<dyn AsyncWrite + Send + Unpin>,
}

impl ConnectionParts {
    /// Uses `reader` for package decoding and `writer` for the session's send queue.
    pub fn new(
        reader: impl AsyncRead + Send + Unpin + 'static,
        writer: impl AsyncWrite + Send + Unpin + 'static,
    ) -> Self {
        Self {
            reader: Box::new(reader),
            writer: Box::new(writer),
        }
    }

    /// Splits a bidirectional stream into the reader and writer of a session.
    pub fn from_stream(stream: impl Stream) -> Self {
        let (reader, writer) = tokio::io::split(stream);
        Self::new(reader, writer)
    }
}

/// Connection settings for one listener. Use [`ServerBuilder::listen_with`](crate::ServerBuilder::listen_with)
/// when adding a TCP listener, or [`ServerBuilder::configure_listeners`](crate::ServerBuilder::configure_listeners)
/// to customize listeners already in the server options.
#[derive(Default)]
pub struct ListenerSetup {
    pub(crate) layers: Vec<Box<dyn DynStreamLayer>>,
    pub(crate) factory: Option<Box<dyn DynConnectionFactory>>,
}

impl ListenerSetup {
    pub(crate) fn is_empty(&self) -> bool {
        self.layers.is_empty() && self.factory.is_none()
    }

    /// Adds a layer after all server-wide layers. Local layers run in registration order.
    pub fn stream_layer(mut self, layer: impl StreamLayer) -> Self {
        self.layers.push(Box::new(layer));
        self
    }

    /// Replaces the server-wide factory for this listener only.
    pub fn connection_factory(mut self, factory: impl ConnectionFactory) -> Self {
        self.factory = Some(Box::new(factory));
        self
    }
}

pub(crate) trait DynConnectionFactory: Send + Sync {
    fn create<'a>(
        &'a self,
        stream: BoxStream,
        info: &'a ConnectionInfo,
    ) -> BoxFuture<'a, io::Result<ConnectionParts>>;
}

impl<F: ConnectionFactory> DynConnectionFactory for F {
    fn create<'a>(
        &'a self,
        stream: BoxStream,
        info: &'a ConnectionInfo,
    ) -> BoxFuture<'a, io::Result<ConnectionParts>> {
        Box::pin(ConnectionFactory::create(self, stream, info))
    }
}
