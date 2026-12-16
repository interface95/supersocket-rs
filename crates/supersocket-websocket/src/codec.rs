//! Post-HTTP-upgrade WebSocket configuration, standalone paired data codec, and async stream
//! adapter.

use std::{borrow::Cow, fmt, io};

use bytes::{Buf, Bytes, BytesMut};
use supersocket_connection::ReadError;
use supersocket_proto::ProtocolError;
use supersocket_server::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{
    CloseCode, CloseFrame, HandshakeRequest, Message,
    deflate::{self, Accepted, Setup},
    extension::{
        InboundStep, OutboundPipeline, OutboundStep, OutboundSteps, RsvBits, WebSocketExtension,
        share_extension,
    },
    filter::{FrameFilter, Package},
    frame::{
        FIN, MAX_CLOSE_FRAME, MAX_CONTROL_PAYLOAD, OP_BINARY, OP_CONTINUATION, OP_PING, OP_PONG,
        OP_TEXT, close_frame, random_bytes, write_frame,
    },
};

const DEFAULT_MAX_MESSAGE_SIZE: usize = 1024 * 1024;
const READ_CHUNK_SIZE: usize = 4 * 1024;

/// Which side of an upgraded WebSocket connection a codec or stream speaks.
///
/// Per RFC 6455 section 5.1, a [`Client`](Self::Client) masks every outbound frame and rejects
/// masked inbound frames, whereas a [`Server`](Self::Server) sends unmasked frames and rejects
/// unmasked inbound frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WebSocketRole {
    /// The server side: requires masked inbound frames and sends unmasked outbound frames.
    Server,
    /// The client side: requires unmasked inbound frames and masks every outbound frame.
    Client,
}

/// An inbound WebSocket item decoded from a post-upgrade data stream.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum WebSocketEvent {
    /// A complete text or binary message, reassembled across fragments and decoded through any
    /// negotiated extensions.
    Message(Message),
    /// A ping control frame (`<= 125` bytes).
    Ping(Bytes),
    /// A pong control frame (`<= 125` bytes).
    Pong(Bytes),
    /// A close control frame starting or answering the closing handshake.
    Close(Option<CloseFrame>),
}

/// A WebSocket protocol violation detected while decoding frames after the HTTP upgrade.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebSocketProtocolError {
    code: CloseCode,
    reason: Cow<'static, str>,
}

impl WebSocketProtocolError {
    pub(crate) fn new(code: CloseCode, reason: impl Into<Cow<'static, str>>) -> Self {
        Self {
            code,
            reason: reason.into(),
        }
    }

    /// The RFC 6455 close code to answer the peer with (such as `1002`, `1007`, or `1009`).
    pub fn code(&self) -> CloseCode {
        self.code
    }

    /// Why the peer's frame or message violated the protocol.
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl fmt::Display for WebSocketProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "WebSocket protocol error ({}): {}",
            self.code, self.reason
        )
    }
}

impl std::error::Error for WebSocketProtocolError {}

impl From<WebSocketProtocolError> for ProtocolError {
    fn from(error: WebSocketProtocolError) -> Self {
        ProtocolError::new(error.to_string())
    }
}

impl From<WebSocketProtocolError> for io::Error {
    fn from(error: WebSocketProtocolError) -> Self {
        io::Error::new(io::ErrorKind::InvalidData, error)
    }
}

/// Configures a post-HTTP-upgrade WebSocket data session for [`WebSocketCodec`],
/// [`WebSocketStream`], or [`WebSocketServer::serve_upgraded`](crate::WebSocketServer::serve_upgraded).
pub struct WebSocketUpgrade {
    role: WebSocketRole,
    max_message_size: Option<usize>,
    buffered: Bytes,
    request: Option<HandshakeRequest>,
    protocol: Option<String>,
    deflate: Option<(usize, Setup)>,
    extensions: Vec<Box<dyn WebSocketExtension>>,
}

impl WebSocketUpgrade {
    /// Starts configuring a post-upgrade WebSocket connection for `role`.
    pub fn new(role: WebSocketRole) -> Self {
        Self {
            role,
            max_message_size: None,
            buffered: Bytes::new(),
            request: None,
            protocol: None,
            deflate: None,
            extensions: Vec::new(),
        }
    }

    /// Starts configuring a server-side post-upgrade WebSocket connection.
    pub fn server() -> Self {
        Self::new(WebSocketRole::Server)
    }

    /// Starts configuring a client-side post-upgrade WebSocket connection.
    pub fn client() -> Self {
        Self::new(WebSocketRole::Client)
    }

    /// The endpoint role (`Server` or `Client`).
    pub fn role(&self) -> WebSocketRole {
        self.role
    }

    /// Sets the maximum frame and message size in bytes (including decompressed or
    /// extension-decoded payloads). Defaults to 1 MiB for standalone codecs and streams, or to the
    /// server's `max_package_length` in
    /// [`WebSocketServer::serve_upgraded`](crate::WebSocketServer::serve_upgraded).
    pub fn max_message_size(mut self, max_size: usize) -> Self {
        self.max_message_size = Some(max_size);
        self
    }

    /// Supplies bytes already read past the HTTP `\r\n\r\n` terminator during the external upgrade
    /// handshake so they are decoded before new bytes from the transport.
    pub fn buffered(mut self, bytes: impl Into<Bytes>) -> Self {
        let bytes = bytes.into();
        self.buffered = if bytes.is_empty() {
            Bytes::new()
        } else {
            bytes
        };
        self
    }

    /// Attaches the HTTP request metadata from the external upgrade handshake, exposed by
    /// [`WebSocketSession::request`](crate::WebSocketSession::request).
    pub fn request(mut self, request: HandshakeRequest) -> Self {
        self.request = Some(request);
        self
    }

    /// Records the negotiated WebSocket subprotocol, if one was selected during the external
    /// upgrade handshake.
    pub fn protocol(mut self, protocol: impl Into<String>) -> Self {
        self.protocol = Some(protocol.into());
        self
    }

    /// Enables pre-negotiated `permessage-deflate` compression (owning [`RsvBits::RSV1`]) with
    /// `options` at this position in the negotiated extension sequence.
    #[cfg(feature = "deflate")]
    pub fn compression(mut self, options: crate::CompressionOptions) -> Self {
        self.deflate = Some((self.extensions.len(), options));
        self
    }

    /// Appends a pre-negotiated [`WebSocketExtension`], applied after any extensions added before
    /// it on outbound messages and in reverse order on inbound messages.
    pub fn extension(mut self, extension: impl WebSocketExtension) -> Self {
        self.extensions.push(Box::new(extension));
        self
    }

    /// Validates options and builds a standalone bidirectional [`WebSocketCodec`].
    ///
    /// Fails with [`Error::InvalidOptions`] if `max_message_size` is zero or if two configured
    /// extensions claim overlapping [`RsvBits`].
    pub fn build_codec(self) -> Result<WebSocketCodec, Error> {
        let max_size = self.max_message_size.unwrap_or(DEFAULT_MAX_MESSAGE_SIZE);
        if max_size == 0 {
            return Err(Error::InvalidOptions(
                "max_message_size must be greater than zero".into(),
            ));
        }

        let (rsv, inbound, outbound) = build_pipeline(self.role, self.deflate, self.extensions)?;
        let filter = FrameFilter::with_pipeline(self.role, max_size, rsv, inbound);
        let buffered = if self.buffered.is_empty() {
            BytesMut::new()
        } else {
            BytesMut::from(self.buffered)
        };

        Ok(WebSocketCodec {
            decoder: WebSocketDecoder { filter, buffered },
            encoder: WebSocketEncoder {
                role: self.role,
                steps: outbound,
                closed: false,
            },
        })
    }

    /// Wraps an already-upgraded async I/O `stream` into a [`WebSocketStream`], decoding any
    /// [`buffered`](Self::buffered) tail bytes first.
    pub fn into_stream<S>(self, stream: S) -> Result<WebSocketStream<S>, Error>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let protocol = self.protocol.clone();
        let mut codec = self.build_codec()?;
        let read_buf = std::mem::take(&mut codec.decoder.buffered);

        Ok(WebSocketStream {
            stream,
            codec,
            read_buf,
            write_buf: BytesMut::new(),
            protocol,
            close_frame: None,
            peer_closed: false,
            eof: false,
        })
    }

    pub(crate) fn into_server_upgraded(
        self,
        server_max_size: usize,
    ) -> Result<(Bytes, UpgradedSession, FrameFilter), Error> {
        if self.role != WebSocketRole::Server {
            return Err(Error::InvalidOptions(
                "WebSocketServer::serve_upgraded requires WebSocketRole::Server".into(),
            ));
        }

        let max_size = match self.max_message_size {
            Some(0) => {
                return Err(Error::InvalidOptions(
                    "max_message_size must be greater than zero".into(),
                ));
            }
            Some(limit) if limit > server_max_size => {
                return Err(Error::InvalidOptions(
                    "upgrade max_message_size exceeds server max_package_length".into(),
                ));
            }
            Some(limit) => limit,
            None => server_max_size,
        };

        if self.extensions.is_empty() {
            let accepted = self
                .deflate
                .map(|(_, options)| deflate::accepted_for_role(WebSocketRole::Server, options));
            let filter = FrameFilter::new(
                WebSocketRole::Server,
                max_size,
                accepted.as_ref().map(Accepted::decoder),
            );
            let session = UpgradedSession {
                request: self.request,
                protocol: self.protocol,
                deflate: accepted,
                outbound: None,
            };
            return Ok((self.buffered, session, filter));
        }

        let (rsv, inbound, outbound) =
            build_pipeline(WebSocketRole::Server, self.deflate, self.extensions)?;
        let filter = FrameFilter::with_pipeline(WebSocketRole::Server, max_size, rsv, inbound);
        let session = UpgradedSession {
            request: self.request,
            protocol: self.protocol,
            deflate: None,
            outbound: Some(OutboundPipeline::new(outbound)),
        };

        Ok((self.buffered, session, filter))
    }
}

impl fmt::Debug for WebSocketUpgrade {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketUpgrade")
            .field("role", &self.role)
            .field("max_message_size", &self.max_message_size)
            .field("buffered_len", &self.buffered.len())
            .field("protocol", &self.protocol)
            .field("extensions", &self.extensions.len())
            .finish_non_exhaustive()
    }
}

pub(crate) struct UpgradedSession {
    pub(crate) request: Option<HandshakeRequest>,
    pub(crate) protocol: Option<String>,
    pub(crate) deflate: Option<Accepted>,
    pub(crate) outbound: Option<OutboundPipeline>,
}

fn build_pipeline(
    role: WebSocketRole,
    deflate: Option<(usize, Setup)>,
    extensions: Vec<Box<dyn WebSocketExtension>>,
) -> Result<(RsvBits, Vec<InboundStep>, OutboundSteps), Error> {
    let mut claimed = RsvBits::NONE;
    let mut inbound = Vec::new();
    let mut outbound = Vec::new();

    #[cfg(feature = "deflate")]
    if deflate.is_some() {
        claimed |= RsvBits::RSV1;
    }
    #[cfg(not(feature = "deflate"))]
    let _ = (role, deflate);

    for extension in extensions {
        let ext_rsv = extension.rsv();
        if claimed.intersects(ext_rsv) {
            return Err(Error::InvalidOptions(
                "conflicting WebSocket extension RSV bits".into(),
            ));
        }

        claimed |= ext_rsv;
        let shared = share_extension(extension);
        inbound.push(InboundStep::Custom {
            rsv: ext_rsv,
            extension: shared.clone(),
        });
        outbound.push(OutboundStep::Custom {
            rsv: ext_rsv,
            extension: shared,
        });
    }

    #[cfg(feature = "deflate")]
    if let Some((index, options)) = deflate {
        let accepted = deflate::accepted_for_role(role, options);
        inbound.insert(index, InboundStep::Deflate(accepted.decoder()));
        outbound.insert(index, OutboundStep::Deflate(accepted.step_encoder()));
    }
    Ok((claimed, inbound, OutboundSteps::new(outbound)))
}

/// Standalone paired post-HTTP-upgrade WebSocket data codec (`decoder` + `encoder`).
///
/// Created with [`WebSocketUpgrade::build_codec`]. Use [`split`](Self::split) when inbound
/// decoding and outbound encoding live in separate owners.
pub struct WebSocketCodec {
    decoder: WebSocketDecoder,
    encoder: WebSocketEncoder,
}

impl WebSocketCodec {
    /// Starts configuring a post-upgrade codec for `role`.
    pub fn builder(role: WebSocketRole) -> WebSocketUpgrade {
        WebSocketUpgrade::new(role)
    }

    /// The endpoint role (`Server` or `Client`).
    pub fn role(&self) -> WebSocketRole {
        self.encoder.role()
    }

    /// The maximum frame and message size in bytes enforced by the decoder.
    pub fn max_message_size(&self) -> usize {
        self.decoder.max_message_size()
    }

    /// Unread bytes currently retained inside the decoder's internal buffer.
    pub fn buffered(&self) -> &[u8] {
        self.decoder.buffered()
    }

    /// Splits this codec into independent inbound [`WebSocketDecoder`] and outbound
    /// [`WebSocketEncoder`] halves.
    pub fn split(self) -> (WebSocketDecoder, WebSocketEncoder) {
        (self.decoder, self.encoder)
    }

    /// Appends `data` to the decoder's internal buffer for subsequent [`decode_next`](Self::decode_next)
    /// calls.
    pub fn feed(&mut self, data: &[u8]) {
        self.decoder.feed(data);
    }

    /// Decodes the next complete [`WebSocketEvent`] from the internal buffer populated by
    /// [`WebSocketUpgrade::buffered`] or [`feed`](Self::feed).
    pub fn decode_next(&mut self) -> Result<Option<WebSocketEvent>, WebSocketProtocolError> {
        self.decoder.decode_next()
    }

    /// Decodes the next complete [`WebSocketEvent`], draining any pre-read buffered tail before
    /// consuming bytes from `src`.
    pub fn decode(
        &mut self,
        src: &mut BytesMut,
    ) -> Result<Option<WebSocketEvent>, WebSocketProtocolError> {
        self.decoder.decode(src)
    }

    /// Encodes `message` as one WebSocket frame into `dst`.
    pub fn encode_message(&mut self, message: &Message, dst: &mut BytesMut) -> io::Result<()> {
        self.encoder.encode_message(message, dst)
    }

    /// Encodes a text message into `dst`.
    pub fn encode_text(&mut self, text: &str, dst: &mut BytesMut) -> io::Result<()> {
        self.encoder.encode_text(text, dst)
    }

    /// Encodes a binary message into `dst`.
    pub fn encode_binary(&mut self, data: &[u8], dst: &mut BytesMut) -> io::Result<()> {
        self.encoder.encode_binary(data, dst)
    }

    /// Applies any negotiated compression and extensions to `message`, then encodes it into
    /// fragments of at most `fragment_size` payload bytes in `dst`.
    pub fn encode_fragmented(
        &mut self,
        message: &Message,
        fragment_size: usize,
        dst: &mut BytesMut,
    ) -> io::Result<()> {
        self.encoder.encode_fragmented(message, fragment_size, dst)
    }

    /// Encodes a ping control frame (`<= 125` bytes) into `dst`.
    pub fn encode_ping(&mut self, payload: &[u8], dst: &mut BytesMut) -> io::Result<()> {
        self.encoder.encode_ping(payload, dst)
    }

    /// Encodes a pong control frame (`<= 125` bytes) into `dst`.
    pub fn encode_pong(&mut self, payload: &[u8], dst: &mut BytesMut) -> io::Result<()> {
        self.encoder.encode_pong(payload, dst)
    }

    /// Encodes a close control frame into `dst`, sealing the encoder against further frames.
    pub fn encode_close(
        &mut self,
        code: Option<CloseCode>,
        reason: &str,
        dst: &mut BytesMut,
    ) -> io::Result<()> {
        self.encoder.encode_close(code, reason, dst)
    }
}

impl fmt::Debug for WebSocketCodec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketCodec")
            .field("decoder", &self.decoder)
            .field("encoder", &self.encoder)
            .finish()
    }
}

/// Inbound half of a [`WebSocketCodec`]: validates frame headers and masking for its role,
/// reassembles fragments around interleaved control frames, and runs negotiated extensions.
pub struct WebSocketDecoder {
    filter: FrameFilter,
    buffered: BytesMut,
}

impl WebSocketDecoder {
    /// The endpoint role (`Server` or `Client`).
    pub fn role(&self) -> WebSocketRole {
        self.filter.role()
    }

    /// The maximum frame and message size in bytes enforced by this decoder.
    pub fn max_message_size(&self) -> usize {
        self.filter.max_size()
    }

    /// Unread bytes currently retained inside this decoder's internal buffer.
    pub fn buffered(&self) -> &[u8] {
        &self.buffered
    }

    /// Appends `data` to the internal buffer for [`decode_next`](Self::decode_next).
    pub fn feed(&mut self, data: &[u8]) {
        if !data.is_empty() {
            self.buffered.extend_from_slice(data);
        }
    }

    /// Decodes the next complete [`WebSocketEvent`] from the internal buffer.
    pub fn decode_next(&mut self) -> Result<Option<WebSocketEvent>, WebSocketProtocolError> {
        if self.filter.is_done() {
            return Ok(None);
        }
        let result = decode_from_filter(&mut self.filter, &mut self.buffered);
        if self.buffered.is_empty() {
            self.buffered = BytesMut::new();
        }
        result
    }

    /// Decodes the next complete [`WebSocketEvent`], draining any pre-read buffered tail before
    /// consuming bytes from `src`.
    pub fn decode(
        &mut self,
        src: &mut BytesMut,
    ) -> Result<Option<WebSocketEvent>, WebSocketProtocolError> {
        if self.filter.is_done() {
            return Ok(None);
        }
        while !self.buffered.is_empty() {
            if let Some(event) = self.decode_next()? {
                return Ok(Some(event));
            }
            if src.is_empty() {
                return Ok(None);
            }
            if self.buffered.is_empty() {
                break;
            }

            // Extend only the partial frame. Keep large pipelined tails with the caller.
            let room = self.max_message_size().saturating_sub(self.buffered.len());
            if room == 0 {
                return Err(WebSocketProtocolError::new(
                    CloseCode::MESSAGE_TOO_BIG,
                    "frame too big",
                ));
            }
            let take = room.min(src.len());
            self.buffered.extend_from_slice(&src[..take]);
            src.advance(take);
        }
        decode_from_filter(&mut self.filter, src)
    }
}

impl fmt::Debug for WebSocketDecoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketDecoder")
            .field("role", &self.filter.role())
            .field("max_message_size", &self.filter.max_size())
            .field("buffered_len", &self.buffered.len())
            .finish()
    }
}

fn decode_from_filter(
    filter: &mut FrameFilter,
    buf: &mut BytesMut,
) -> Result<Option<WebSocketEvent>, WebSocketProtocolError> {
    use supersocket_proto::PipelineFilter as _;

    while let Some(package) = filter
        .filter(buf)
        .map_err(|err| WebSocketProtocolError::new(CloseCode::PROTOCOL_ERROR, err.to_string()))?
    {
        match package.0 {
            Package::Fragment => continue,
            Package::Message(message) => return Ok(Some(WebSocketEvent::Message(message))),
            Package::Ping(payload) => return Ok(Some(WebSocketEvent::Ping(payload))),
            Package::Pong(payload) => return Ok(Some(WebSocketEvent::Pong(payload))),
            Package::Close(frame) => return Ok(Some(WebSocketEvent::Close(frame))),
            Package::Violation(code, why) => {
                return Err(WebSocketProtocolError::new(code, why));
            }
            Package::Handshake(_) | Package::Upgraded(_) => {}
        }
    }

    Ok(None)
}

/// Outbound half of a [`WebSocketCodec`]: runs negotiated extensions, applies client masking when
/// required by [`WebSocketRole`], and writes data, fragmented, and control frames.
pub struct WebSocketEncoder {
    role: WebSocketRole,
    steps: OutboundSteps,
    closed: bool,
}

impl WebSocketEncoder {
    /// The endpoint role (`Server` or `Client`).
    pub fn role(&self) -> WebSocketRole {
        self.role
    }

    /// Whether a close frame has already been encoded on this half.
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    fn ensure_open(&self) -> io::Result<()> {
        if self.closed {
            return Err(crate::fragments::closing());
        }

        Ok(())
    }

    fn next_mask(&self) -> Option<[u8; 4]> {
        match self.role {
            WebSocketRole::Server => None,
            WebSocketRole::Client => Some(random_bytes()),
        }
    }

    /// Encodes `message` as one WebSocket frame into `dst`.
    pub fn encode_message(&mut self, message: &Message, dst: &mut BytesMut) -> io::Result<()> {
        match message {
            Message::Text(text) => self.encode_text(text, dst),
            Message::Binary(data) => self.encode_binary(data, dst),
        }
    }

    /// Encodes a text message into `dst`.
    pub fn encode_text(&mut self, text: &str, dst: &mut BytesMut) -> io::Result<()> {
        self.encode_data(OP_TEXT, text.as_bytes(), dst)
    }

    /// Encodes a binary message into `dst`.
    pub fn encode_binary(&mut self, data: &[u8], dst: &mut BytesMut) -> io::Result<()> {
        self.encode_data(OP_BINARY, data, dst)
    }

    fn encode_data(&mut self, opcode: u8, payload: &[u8], dst: &mut BytesMut) -> io::Result<()> {
        self.ensure_open()?;
        let mask = self.next_mask();
        let (rsv, transformed) = self.steps.encode(opcode, payload, false)?;
        write_frame(FIN | rsv.bits() | opcode, transformed, mask, dst);
        self.steps.trim_scratch();
        Ok(())
    }

    /// Applies any negotiated compression and extensions to `message`, then encodes it into
    /// fragments of at most `fragment_size` payload bytes in `dst`, placing negotiated RSV bits on
    /// the initial fragment only.
    pub fn encode_fragmented(
        &mut self,
        message: &Message,
        fragment_size: usize,
        dst: &mut BytesMut,
    ) -> io::Result<()> {
        self.ensure_open()?;
        if fragment_size == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fragment_size must be greater than zero",
            ));
        }

        let (opcode, payload) = match message {
            Message::Text(text) => (OP_TEXT, text.as_bytes()),
            Message::Binary(data) => (OP_BINARY, &data[..]),
        };
        let mask_role = self.role;
        let (rsv, transformed) = self.steps.encode(opcode, payload, false)?;
        if transformed.len() <= fragment_size {
            let mask = (mask_role == WebSocketRole::Client).then(random_bytes);
            write_frame(FIN | rsv.bits() | opcode, transformed, mask, dst);
            self.steps.trim_scratch();
            return Ok(());
        }

        let chunks: Vec<&[u8]> = transformed.chunks(fragment_size).collect();
        let last_index = chunks.len() - 1;
        for (index, chunk) in chunks.into_iter().enumerate() {
            let first = match index {
                0 => rsv.bits() | opcode,
                i if i == last_index => FIN | OP_CONTINUATION,
                _ => OP_CONTINUATION,
            };
            let mask = (mask_role == WebSocketRole::Client).then(random_bytes);
            write_frame(first, chunk, mask, dst);
        }
        self.steps.trim_scratch();
        Ok(())
    }

    /// Encodes a ping control frame (`<= 125` bytes) into `dst`.
    pub fn encode_ping(&mut self, payload: &[u8], dst: &mut BytesMut) -> io::Result<()> {
        self.encode_control(OP_PING, payload, dst)
    }

    /// Encodes a pong control frame (`<= 125` bytes) into `dst`.
    pub fn encode_pong(&mut self, payload: &[u8], dst: &mut BytesMut) -> io::Result<()> {
        self.encode_control(OP_PONG, payload, dst)
    }

    fn encode_control(&mut self, opcode: u8, payload: &[u8], dst: &mut BytesMut) -> io::Result<()> {
        self.ensure_open()?;
        if payload.len() > MAX_CONTROL_PAYLOAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a control frame payload is at most 125 bytes",
            ));
        }

        write_frame(FIN | opcode, payload, self.next_mask(), dst);
        Ok(())
    }

    /// Encodes a close control frame into `dst` and seals this encoder against further frames.
    pub fn encode_close(
        &mut self,
        code: Option<CloseCode>,
        reason: &str,
        dst: &mut BytesMut,
    ) -> io::Result<()> {
        self.ensure_open()?;
        let code = code.map(|code| {
            if code.is_allowed() {
                code
            } else {
                CloseCode::NORMAL
            }
        });
        let mut frame = [0; MAX_CLOSE_FRAME];
        let length = close_frame(code, reason, self.next_mask(), &mut frame);
        dst.extend_from_slice(&frame[..length]);
        self.closed = true;
        Ok(())
    }
}

impl fmt::Debug for WebSocketEncoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketEncoder")
            .field("role", &self.role)
            .field("has_custom_extensions", &self.steps.has_custom())
            .field("closed", &self.closed)
            .finish()
    }
}

/// Async post-HTTP-upgrade WebSocket stream wrapping any `AsyncRead + AsyncWrite + Unpin`
/// transport, created by [`WebSocketUpgrade::into_stream`].
pub struct WebSocketStream<S> {
    stream: S,
    codec: WebSocketCodec,
    read_buf: BytesMut,
    write_buf: BytesMut,
    protocol: Option<String>,
    close_frame: Option<CloseFrame>,
    peer_closed: bool,
    eof: bool,
}

impl<S> WebSocketStream<S> {
    /// The endpoint role (`Server` or `Client`).
    pub fn role(&self) -> WebSocketRole {
        self.codec.role()
    }

    /// The negotiated subprotocol passed to [`WebSocketUpgrade::protocol`], if any.
    pub fn protocol(&self) -> Option<&str> {
        self.protocol.as_deref()
    }

    /// The close frame received from the peer, once one has arrived.
    pub fn close_frame(&self) -> Option<&CloseFrame> {
        self.close_frame.as_ref()
    }

    /// Unwraps the underlying transport and any unread trailing bytes.
    pub fn into_parts(self) -> (S, BytesMut) {
        (self.stream, self.read_buf)
    }
}

impl<S> WebSocketStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    /// Reads the next raw [`WebSocketEvent`] (message, ping, pong, or close) without
    /// automatically answering control frames.
    pub async fn next_event(&mut self) -> Result<Option<WebSocketEvent>, ReadError> {
        if self.peer_closed {
            return Ok(None);
        }
        loop {
            match self.codec.decode(&mut self.read_buf) {
                Ok(Some(event)) => {
                    if let WebSocketEvent::Close(frame) = &event {
                        self.close_frame = frame.clone();
                        self.peer_closed = true;
                    }
                    if self.read_buf.is_empty() {
                        self.read_buf = BytesMut::new();
                    }
                    return Ok(Some(event));
                }
                Ok(None) if self.eof => return Ok(None),
                Ok(None) => {}
                Err(violation) => {
                    self.peer_closed = true;
                    if !self.codec.encoder.is_closed() {
                        let _ = self
                            .send_close_raw(Some(violation.code()), violation.reason())
                            .await;
                    }
                    return Err(ReadError::Protocol(violation.into()));
                }
            }

            let limit = self.codec.max_message_size();
            if self.read_buf.len() >= limit {
                return Err(ReadError::TooLarge { limit });
            }
            let room = (limit - self.read_buf.len()).min(READ_CHUNK_SIZE);
            self.read_buf.reserve(room);
            let read = self.stream.read_buf(&mut self.read_buf).await?;
            if read == 0 {
                self.eof = true;
            }
        }
    }

    /// Waits for the next data [`Message`], automatically answering incoming `Ping` frames with
    /// `Pong` and answering an incoming `Close` frame before returning `Ok(None)`.
    pub async fn receive(&mut self) -> Result<Option<Message>, ReadError> {
        while let Some(event) = self.next_event().await? {
            match event {
                WebSocketEvent::Message(message) => return Ok(Some(message)),
                WebSocketEvent::Ping(payload) => {
                    if !self.codec.encoder.is_closed() {
                        self.pong(&payload).await?;
                    }
                }
                WebSocketEvent::Pong(_) => {}
                WebSocketEvent::Close(frame) => {
                    if !self.codec.encoder.is_closed() {
                        let code = frame.as_ref().map(|frame| frame.code);
                        let _ = self.send_close_raw(code, "").await;
                    }
                    return Ok(None);
                }
            }
        }

        Ok(None)
    }

    /// Sends `message` and flushes the transport.
    pub async fn send(&mut self, message: &Message) -> io::Result<()> {
        self.write_buf.clear();
        self.codec.encode_message(message, &mut self.write_buf)?;
        self.flush_write_buf().await
    }

    /// Sends a text message and flushes the transport.
    pub async fn send_text(&mut self, text: &str) -> io::Result<()> {
        self.write_buf.clear();
        self.codec.encode_text(text, &mut self.write_buf)?;
        self.flush_write_buf().await
    }

    /// Sends a binary message and flushes the transport.
    pub async fn send_binary(&mut self, data: &[u8]) -> io::Result<()> {
        self.write_buf.clear();
        self.codec.encode_binary(data, &mut self.write_buf)?;
        self.flush_write_buf().await
    }

    /// Applies any negotiated compression and extensions to `message`, sends it in fragments of at
    /// most `fragment_size` payload bytes, and flushes the transport.
    pub async fn send_fragmented(
        &mut self,
        message: &Message,
        fragment_size: usize,
    ) -> io::Result<()> {
        self.write_buf.clear();
        self.codec
            .encode_fragmented(message, fragment_size, &mut self.write_buf)?;
        self.flush_write_buf().await
    }

    /// Sends a ping control frame (`<= 125` bytes) and flushes the transport.
    pub async fn ping(&mut self, payload: &[u8]) -> io::Result<()> {
        self.write_buf.clear();
        self.codec.encode_ping(payload, &mut self.write_buf)?;
        self.flush_write_buf().await
    }

    /// Sends a pong control frame (`<= 125` bytes) and flushes the transport.
    pub async fn pong(&mut self, payload: &[u8]) -> io::Result<()> {
        self.write_buf.clear();
        self.codec.encode_pong(payload, &mut self.write_buf)?;
        self.flush_write_buf().await
    }

    /// Sends a close control frame with `code` and `reason` and flushes the transport.
    pub async fn close(&mut self, code: CloseCode, reason: &str) -> io::Result<()> {
        self.send_close_raw(Some(code), reason).await
    }

    async fn send_close_raw(&mut self, code: Option<CloseCode>, reason: &str) -> io::Result<()> {
        self.write_buf.clear();
        self.codec.encode_close(code, reason, &mut self.write_buf)?;
        self.flush_write_buf().await
    }

    async fn flush_write_buf(&mut self) -> io::Result<()> {
        self.stream.write_all(&self.write_buf).await?;
        self.write_buf.clear();
        if self.write_buf.capacity() > 64 * 1024 {
            self.write_buf = BytesMut::new();
        }
        self.stream.flush().await
    }
}

impl<S: fmt::Debug> fmt::Debug for WebSocketStream<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketStream")
            .field("role", &self.role())
            .field("protocol", &self.protocol)
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ExtensionError, MessageKind};

    struct InPlaceNot;

    impl WebSocketExtension for InPlaceNot {
        fn rsv(&self) -> RsvBits {
            RsvBits::RSV3
        }

        fn decode(
            &mut self,
            _kind: MessageKind,
            rsv: RsvBits,
            payload: &mut BytesMut,
            _max_size: usize,
        ) -> Result<(), ExtensionError> {
            if rsv == RsvBits::RSV3 {
                for byte in payload.iter_mut() {
                    *byte = !*byte;
                }
            }
            Ok(())
        }

        fn encode(
            &mut self,
            _kind: MessageKind,
            payload: &mut BytesMut,
        ) -> Result<RsvBits, ExtensionError> {
            for byte in payload.iter_mut() {
                *byte = !*byte;
            }
            Ok(RsvBits::RSV3)
        }
    }

    #[cfg(feature = "deflate")]
    #[test]
    fn pre_negotiated_compression_runs_after_earlier_extensions() {
        let options = crate::CompressionOptions {
            threshold: 0,
            ..Default::default()
        };
        let mut sender = WebSocketUpgrade::server()
            .extension(InPlaceNot)
            .compression(options)
            .build_codec()
            .unwrap();
        let mut wire = BytesMut::new();
        sender.encode_binary(&[1; 256], &mut wire).unwrap();
        assert_eq!(wire[0] & 0x70, 0x50);
        let mut copy = wire.clone();
        copy[0] &= !0x10;
        let mut inflate = WebSocketUpgrade::client()
            .compression(options)
            .build_codec()
            .unwrap();
        assert_eq!(
            inflate.decode(&mut copy).unwrap(),
            Some(WebSocketEvent::Message(Message::from(&[254u8; 256][..])))
        );
        let mut receiver = WebSocketUpgrade::client()
            .extension(InPlaceNot)
            .compression(options)
            .build_codec()
            .unwrap();
        assert_eq!(
            receiver.decode(&mut wire).unwrap(),
            Some(WebSocketEvent::Message(Message::from(&[1u8; 256][..])))
        );
    }

    #[test]
    fn an_extension_cannot_send_a_reserved_close_code() {
        for reserved in [1005, 1006, 1015] {
            let err = ExtensionError::new(CloseCode::new(reserved), "bad code");
            assert_eq!(err.code(), CloseCode::PROTOCOL_ERROR);
        }
    }

    #[test]
    fn completing_a_buffered_prefix_does_not_take_all_following_frames() {
        let mut reader = WebSocketUpgrade::client()
            .max_message_size(32)
            .buffered(Bytes::from_static(b"\x81"))
            .build_codec()
            .unwrap();
        let mut input = BytesMut::from(&b"\x01a"[..]);
        for _ in 0..50 {
            input.extend_from_slice(b"\x81\x01b");
        }
        assert_eq!(
            reader.decode(&mut input).unwrap(),
            Some(WebSocketEvent::Message(Message::from("a")))
        );
        assert!(input.len() >= 120);
        for _ in 0..50 {
            assert_eq!(
                reader.decode(&mut input).unwrap(),
                Some(WebSocketEvent::Message(Message::from("b")))
            );
        }
        assert!(reader.buffered().is_empty() && input.is_empty());
    }

    #[test]
    fn in_place_extension_reuses_inbound_buffer_and_feed_decode_next_drains_tail() {
        let mut client = WebSocketCodec::builder(WebSocketRole::Client)
            .extension(InPlaceNot)
            .build_codec()
            .unwrap();
        let mut server = WebSocketCodec::builder(WebSocketRole::Server)
            .extension(InPlaceNot)
            .build_codec()
            .unwrap();

        let mut wire = BytesMut::new();
        client.encode_binary(b"zero-copy", &mut wire).unwrap();
        let payload_ptr = wire[6..].as_ptr();
        let event = server.decode(&mut wire).unwrap().unwrap();
        let WebSocketEvent::Message(Message::Binary(decoded)) = event else {
            panic!("expected binary message");
        };
        assert_eq!(&decoded[..], b"zero-copy");
        assert_eq!(decoded.as_ptr(), payload_ptr);

        // feed + decode_next across arbitrary byte chunks.
        let mut reply = BytesMut::new();
        server.encode_text("chunked-reply", &mut reply).unwrap();
        for chunk in reply.chunks(3) {
            client.feed(chunk);
        }
        assert_eq!(
            client.decode_next().unwrap(),
            Some(WebSocketEvent::Message(Message::from("chunked-reply")))
        );
        assert_eq!(client.decode_next().unwrap(), None);
        assert!(client.buffered().is_empty());
    }
}
