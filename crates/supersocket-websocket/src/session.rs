use std::{fmt, io, net::SocketAddr, ops::Deref};

use supersocket_server::{CloseReason, Extensions, ServerInfo, Session};

use crate::{
    CloseCode, CloseFrame, FragmentWriter, HandshakeRequest, Message, MessageKind, WebSocketState,
    fragments::{FrameSink, closing},
    frame::{FIN, MAX_CONTROL_PAYLOAD, OP_BINARY, OP_PING, OP_TEXT, RSV1},
    handshake::NO_REQUEST,
    server::{send_close, send_frame, try_send_frame},
};

/// A WebSocket connection on the server, handed to the handlers of a
/// [`WebSocketServer`](crate::WebSocketServer). Cloning is cheap; clones refer to the same
/// connection. Dereferences to your session state `S`.
pub struct WebSocketSession<S = ()> {
    session: Session<WebSocketState<S>>,
}

impl<S> WebSocketSession<S> {
    /// The underlying session.
    pub fn session(&self) -> &Session<WebSocketState<S>> {
        &self.session
    }

    /// Unique id of the session within its server.
    pub fn id(&self) -> u64 {
        self.session.id()
    }

    /// Address of the client.
    pub fn remote_addr(&self) -> SocketAddr {
        self.session.remote_addr()
    }

    /// Local address the client connected to.
    pub fn local_addr(&self) -> SocketAddr {
        self.session.local_addr()
    }

    /// Whether the connection uses TLS (`wss://`).
    pub fn is_secure(&self) -> bool {
        self.session.is_secure()
    }

    /// Data attached to this session.
    pub fn extensions(&self) -> &Extensions {
        self.session.extensions()
    }

    /// The server this session belongs to.
    pub fn server(&self) -> &ServerInfo<WebSocketState<S>> {
        self.session.server()
    }

    /// The connected sessions of the server, for broadcasting.
    pub fn sessions(&self) -> Vec<WebSocketSession<S>> {
        crate::server::sessions(self.server())
    }

    /// The HTTP request that opened the connection. Before it arrived, which only middleware
    /// can observe, it is empty.
    pub fn request(&self) -> &HandshakeRequest {
        self.session.request.get().unwrap_or(&NO_REQUEST)
    }

    /// The subprotocol chosen during the handshake.
    pub fn protocol(&self) -> Option<&str> {
        self.session.protocol.get().map(String::as_str)
    }

    /// The `Sec-WebSocket-Extensions` header value negotiated during the opening handshake, if
    /// any.
    pub fn negotiated_extensions(&self) -> Option<&str> {
        self.session.negotiated_extensions.get().map(String::as_str)
    }

    /// The code and reason the client gave when it closed the connection.
    pub fn close_frame(&self) -> Option<&CloseFrame> {
        self.session.close_frame.get()
    }

    /// Whether the connection is closed or closing.
    pub fn is_closed(&self) -> bool {
        self.session.sending.is_closing() || self.session.is_closed()
    }

    /// Completes once the connection is closed or closing.
    pub async fn closed(&self) {
        self.session.sending.closed(self.session.closed()).await;
    }

    fn ensure_upgraded(&self) -> io::Result<()> {
        if !self.session.is_handshake_complete() {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "the WebSocket handshake is not complete",
            ));
        }

        Ok(())
    }

    /// Sends `message`.
    pub async fn send(&self, message: &Message) -> io::Result<()> {
        match message {
            Message::Text(text) => self.send_text(text).await,
            Message::Binary(data) => self.send_binary(data).await,
        }
    }

    /// Sends a text message. Messages from concurrent calls are never interleaved. Fails once
    /// the connection is closing.
    pub async fn send_text(&self, text: &str) -> io::Result<()> {
        self.send_data(OP_TEXT, text.as_bytes()).await
    }

    /// Sends a binary message, like [`send_text`](Self::send_text).
    pub async fn send_binary(&self, data: &[u8]) -> io::Result<()> {
        self.send_data(OP_BINARY, data).await
    }

    /// Queues `message` without waiting: fails with
    /// [`ErrorKind::WouldBlock`](io::ErrorKind::WouldBlock) while the send buffer limit is
    /// reached. For broadcasts, where a client that reads slowly should be skipped rather than
    /// hold up the others. With compression that shares a window between messages, the message
    /// is sent uncompressed, since waiting for the window is not an option.
    pub fn try_send(&self, message: &Message) -> io::Result<()> {
        self.ensure_upgraded()?;
        if self.session.is_closed() {
            return Err(closing());
        }

        let _sending = self.session.sending.try_read()?;
        let (opcode, payload) = match message {
            Message::Text(text) => (OP_TEXT, text.as_bytes()),
            Message::Binary(data) => (OP_BINARY, &data[..]),
        };
        if let Some(outbound) = self.session.outbound.get() {
            return outbound.try_send(&self.session, opcode, payload);
        }
        if let Some(encoder) = self.session.compression.get() {
            if let Some(compressed) = encoder.encode_now(payload) {
                return try_send_frame(&self.session, FIN | RSV1 | opcode, &compressed);
            }
        }
        try_send_frame(&self.session, FIN | opcode, payload)
    }

    /// Sends a ping with up to 125 bytes of `payload`; the client answers with a pong.
    pub async fn ping(&self, payload: &[u8]) -> io::Result<()> {
        self.ensure_upgraded()?;
        if payload.len() > MAX_CONTROL_PAYLOAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a ping payload is at most 125 bytes",
            ));
        }
        send_frame(&self.session, FIN | OP_PING, payload).await
    }

    /// Sends a message in fragments, for a message too large to hold in memory or produced over
    /// time; see [`FragmentWriter`]. Other messages wait until it is finished. The message is
    /// not compressed.
    ///
    /// ```
    /// use supersocket_websocket::{MessageKind, WebSocketSession};
    ///
    /// # async fn run(session: WebSocketSession, chunks: Vec<Vec<u8>>) -> std::io::Result<()> {
    /// let mut message = session.send_fragmented(MessageKind::Binary).await?;
    /// for chunk in &chunks {
    ///     message.write(chunk).await?;
    /// }
    /// message.finish(b"").await
    /// # }
    /// ```
    pub async fn send_fragmented(&self, kind: MessageKind) -> io::Result<FragmentWriter<'_>>
    where
        S: Send + Sync + 'static,
    {
        self.ensure_upgraded()?;
        if self.session.outbound.get().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "streaming fragments are not supported when custom WebSocket extensions are active",
            ));
        }
        if self.is_closed() {
            return Err(closing());
        }

        let sending = self.session.sending.write(self.session.closed()).await?;
        if self.session.is_closed() {
            return Err(closing());
        }

        Ok(FragmentWriter::new(&self.session, sending, kind))
    }

    async fn send_data(&self, opcode: u8, payload: &[u8]) -> io::Result<()> {
        self.ensure_upgraded()?;
        let _sending = self.session.sending.read(self.session.closed()).await?;
        if let Some(outbound) = self.session.outbound.get() {
            return outbound.send(&self.session, opcode, payload).await;
        }
        if let Some(encoder) = self.session.compression.get() {
            // With a shared window, a frame that a cancelled send left behind goes first.
            loop {
                let encoded = encoder.encode(opcode, payload).await;
                let (first, data) = encoded.frame(opcode, payload);
                send_frame(&self.session, first, data).await?;
                if encoded.finish() {
                    return Ok(());
                }
            }
        }
        send_frame(&self.session, FIN | opcode, payload).await
    }
}

impl<S: Send + Sync + 'static> WebSocketSession<S> {
    /// Starts the closing handshake: queues a close frame with `code` and `reason` as the last
    /// data, then closes the connection when the client answers, or after the close timeout.
    /// Fails when the connection is already closing. A code that may not
    /// be sent (see [`CloseCode::is_allowed`]) is replaced by 1000, and a reason longer than 123
    /// bytes is cut short.
    pub fn close(&self, code: CloseCode, reason: &str) -> io::Result<()> {
        self.ensure_upgraded()?;
        if self.session.is_closed() || !self.session.sending.start_close() {
            return Err(closing());
        }

        let code = if code.is_allowed() {
            code
        } else {
            CloseCode::NORMAL
        };
        let sent = send_close(&self.session, Some(code), reason);
        let session = self.session.clone();
        let limit = session.server().options().close_timeout;
        tokio::spawn(async move {
            if tokio::time::timeout(limit, session.closed()).await.is_err() {
                session.close(CloseReason::LocalClosed);
            }
        });
        sent
    }
}

impl<S: Send + Sync + 'static> FrameSink for Session<WebSocketState<S>> {
    fn send_frame<'a>(
        &'a self,
        first: u8,
        payload: &'a [u8],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<()>> + Send + 'a>> {
        Box::pin(send_frame(self, first, payload))
    }

    fn try_send_frame(&self, first: u8, payload: &[u8]) -> io::Result<()> {
        if self.sending.is_closing() || self.is_closed() {
            return Err(closing());
        }

        try_send_frame(self, first, payload)
    }

    fn abandon(&self) {
        // A close frame can already have sealed the queue. Keep reading for its reply.
        if !self.sending.is_closing() && !self.is_closed() {
            self.close(CloseReason::LocalClosed);
        }
    }
}

impl<S> Clone for WebSocketSession<S> {
    fn clone(&self) -> Self {
        Self {
            session: self.session.clone(),
        }
    }
}

impl<S> Deref for WebSocketSession<S> {
    type Target = S;

    fn deref(&self) -> &S {
        &self.session.user
    }
}

impl<S> From<Session<WebSocketState<S>>> for WebSocketSession<S> {
    fn from(session: Session<WebSocketState<S>>) -> Self {
        Self { session }
    }
}

impl<S> fmt::Debug for WebSocketSession<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketSession")
            .field("id", &self.session.id())
            .field("remote_addr", &self.session.remote_addr())
            .field("path", &self.request().path())
            .finish_non_exhaustive()
    }
}
