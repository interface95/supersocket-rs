//! The pipeline filters of a WebSocket connection: [`HeadFilter`] reads the HTTP head that opens
//! it, then switches to [`FrameFilter`], like SuperSocket's WebSocket pipeline filters.

use std::{borrow::Cow, fmt, sync::Arc};

use bytes::{Buf, Bytes, BytesMut};
use supersocket_proto::{BoxFilter, PipelineFilter, ProtocolError};

use crate::{
    CloseCode, CloseFrame, Message, MessageKind, WebSocketRole,
    codec::UpgradedSession,
    deflate::{self, Accepted, DecodeError, Decoder, Setup},
    extension::{
        InboundStep, OutboundPipeline, RsvBits, ServerExtensions, WebSocketExtensionFactory,
        decode_inbound, negotiate_server,
    },
    frame::{
        MAX_CONTROL_PAYLOAD, MAX_HEADER_SIZE, OP_BINARY, OP_CLOSE, OP_CONTINUATION, OP_PING,
        OP_PONG, OP_TEXT, apply_mask,
    },
    handshake::{Head, HeadError, MAX_HEAD_SIZE, head_length, parse_head},
};

pub(crate) use crate::WebSocketRole as Role;

/// A package produced by a WebSocket connection's pipeline filters.
pub struct WebSocketPackage(pub(crate) Package);

impl WebSocketPackage {
    /// Borrows a complete text or binary message, including reassembled fragments.
    /// Handshakes, control frames, partial messages and protocol errors return `None`.
    pub fn message(&self) -> Option<&Message> {
        match &self.0 {
            Package::Message(message) => Some(message),
            _ => None,
        }
    }
}

impl fmt::Debug for WebSocketPackage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketPackage").finish_non_exhaustive()
    }
}

pub(crate) enum Package {
    /// The HTTP head that opens the connection: the client's request or the server's response,
    /// with what was negotiated from it.
    Handshake(Result<Box<Handshake>, HeadError>),
    /// Synthetic opening package for an externally upgraded server stream (`serve_upgraded`).
    Upgraded(Box<UpgradedSession>),
    /// A complete non-final data frame, so the reader can reset its per-frame byte budget.
    Fragment,
    Message(Message),
    Ping(Bytes),
    Pong(Bytes),
    /// The peer started or answered the closing handshake.
    Close(Option<CloseFrame>),
    /// The peer broke the protocol, so the connection must be closed with this code.
    Violation(CloseCode, Cow<'static, str>),
}

/// A handshake head that was read, and the extensions negotiated from it, if any.
pub(crate) struct Handshake {
    pub(crate) head: Head,
    pub(crate) deflate: Option<Accepted>,
    pub(crate) extension_response: Option<String>,
    pub(crate) outbound: Option<OutboundPipeline>,
}

/// Reads the HTTP head that opens a connection, then switches to a [`FrameFilter`].
pub(crate) struct HeadFilter {
    role: WebSocketRole,
    max_size: usize,
    /// Settings for negotiating per-message compression, if it is offered at all.
    deflate: Option<Setup>,
    extensions: Arc<[Arc<dyn WebSocketExtensionFactory>]>,
    searched: usize,
    next: Option<FrameFilter>,
    failed: bool,
}

impl HeadFilter {
    /// A filter for `role` whose frames and messages may be at most `max_size` bytes, and which
    /// negotiates per-message compression with `deflate`.
    #[cfg_attr(not(any(feature = "client", fuzzing, test)), allow(dead_code))]
    pub(crate) fn new(role: WebSocketRole, max_size: usize, deflate: Option<Setup>) -> Self {
        Self::with_extensions(role, max_size, deflate, Arc::from([]))
    }

    pub(crate) fn with_extensions(
        role: WebSocketRole,
        max_size: usize,
        deflate: Option<Setup>,
        extensions: Arc<[Arc<dyn WebSocketExtensionFactory>]>,
    ) -> Self {
        Self {
            role,
            max_size,
            deflate,
            extensions,
            searched: 0,
            next: None,
            failed: false,
        }
    }
}

impl PipelineFilter for HeadFilter {
    type Package = WebSocketPackage;

    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<WebSocketPackage>, ProtocolError> {
        if self.failed {
            buf.clear();
            return Ok(None);
        }
        let head = match head_length(buf, self.searched) {
            Some(length) if length > MAX_HEAD_SIZE.min(self.max_size) => Err(HeadError::TooLarge),
            Some(length) => {
                self.searched = 0;
                parse_head(&buf.split_to(length))
            }
            // A larger head would fail the read buffer's limit without an HTTP answer.
            None if buf.len() >= MAX_HEAD_SIZE.min(self.max_size) => Err(HeadError::TooLarge),
            None => {
                self.searched = buf.len();
                return Ok(None);
            }
        };
        let (handshake, next_filter) = match head {
            Err(error) => (Err(error), None),
            Ok(head) => match self.role {
                WebSocketRole::Server => {
                    match negotiate_server(&head, self.deflate, &self.extensions) {
                        Err(why) => (Err(HeadError::Malformed(why)), None),
                        Ok(ServerExtensions::None) => (
                            Ok(Handshake {
                                head,
                                deflate: None,
                                extension_response: None,
                                outbound: None,
                            }),
                            Some(FrameFilter::new(self.role, self.max_size, None)),
                        ),
                        #[cfg(feature = "deflate")]
                        Ok(ServerExtensions::DeflateOnly(accepted)) => {
                            let decoder = accepted.decoder();
                            let response = accepted.response().to_owned();
                            (
                                Ok(Handshake {
                                    head,
                                    deflate: Some(accepted),
                                    extension_response: Some(response),
                                    outbound: None,
                                }),
                                Some(FrameFilter::new(self.role, self.max_size, Some(decoder))),
                            )
                        }
                        Ok(ServerExtensions::Pipeline {
                            response,
                            rsv,
                            inbound,
                            outbound,
                        }) => (
                            Ok(Handshake {
                                head,
                                deflate: None,
                                extension_response: Some(response),
                                outbound: Some(outbound),
                            }),
                            Some(FrameFilter::with_pipeline(
                                self.role,
                                self.max_size,
                                rsv,
                                inbound,
                            )),
                        ),
                    }
                }
                WebSocketRole::Client => {
                    let negotiated = match self.deflate {
                        Some(setup) => deflate::negotiate(self.role, &head, setup)
                            .map_err(HeadError::Malformed),
                        None => Ok(None),
                    };
                    match negotiated {
                        Err(error) => (Err(error), None),
                        Ok(deflate) => {
                            let decoder = deflate.as_ref().map(Accepted::decoder);
                            (
                                Ok(Handshake {
                                    head,
                                    deflate,
                                    extension_response: None,
                                    outbound: None,
                                }),
                                Some(FrameFilter::new(self.role, self.max_size, decoder)),
                            )
                        }
                    }
                }
            },
        };
        match next_filter {
            Some(filter) => self.next = Some(filter),
            // The connection is about to be closed; ignore whatever follows.
            None => self.failed = true,
        }
        Ok(Some(WebSocketPackage(Package::Handshake(
            handshake.map(Box::new),
        ))))
    }

    fn next_filter(&mut self) -> Option<BoxFilter<WebSocketPackage>> {
        self.next
            .take()
            .map(|filter| Box::new(filter) as BoxFilter<WebSocketPackage>)
    }

    fn reset(&mut self) {
        self.searched = 0;
    }
}

type Violation = (CloseCode, Cow<'static, str>);

const fn invalid_text() -> Violation {
    (
        CloseCode::INVALID_PAYLOAD,
        Cow::Borrowed("text is not valid UTF-8"),
    )
}

/// Cuts frames, unmasks them and joins fragments into messages. Breaking the protocol produces
/// a violation package, after which the rest of the input is ignored, as it is after a close frame.
pub(crate) struct FrameFilter {
    role: WebSocketRole,
    max_size: usize,
    /// Decompresses messages on the fast path when no custom extension pipeline is active.
    deflate: Option<Decoder>,
    /// Ordered inbound extension steps when custom extensions (or a standalone codec) are active.
    pipeline: Vec<InboundStep>,
    /// Reserved bits negotiated for data frames on this connection.
    negotiated_rsv: RsvBits,
    /// The fragmented message being received.
    partial: Option<Partial>,
    done: bool,
}

struct Partial {
    opcode: u8,
    payload: BytesMut,
    /// How many bytes of a text message are known to be valid UTF-8.
    valid: usize,
    /// Reserved bits from the initial frame of this message.
    rsv: u8,
    /// Whether wire bytes may be transformed so UTF-8 must be checked after `finish`.
    transformed: bool,
}

impl FrameFilter {
    pub(crate) fn new(role: WebSocketRole, max_size: usize, deflate: Option<Decoder>) -> Self {
        let negotiated_rsv = if deflate.is_some() {
            RsvBits::RSV1
        } else {
            RsvBits::NONE
        };
        Self {
            role,
            max_size,
            deflate,
            pipeline: Vec::new(),
            negotiated_rsv,
            partial: None,
            done: false,
        }
    }

    pub(crate) fn with_pipeline(
        role: WebSocketRole,
        max_size: usize,
        negotiated_rsv: RsvBits,
        pipeline: Vec<InboundStep>,
    ) -> Self {
        Self {
            role,
            max_size,
            deflate: None,
            pipeline,
            negotiated_rsv,
            partial: None,
            done: false,
        }
    }

    pub(crate) fn role(&self) -> WebSocketRole {
        self.role
    }

    pub(crate) fn is_done(&self) -> bool {
        self.done
    }

    pub(crate) fn max_size(&self) -> usize {
        self.max_size
    }

    fn check(&self, header: &Header) -> Result<(), Violation> {
        let protocol_error =
            |why: &'static str| Err((CloseCode::PROTOCOL_ERROR, Cow::Borrowed(why)));
        if (header.length_code == 126 && header.length < 126)
            || (header.length_code == 127 && header.length < 65536)
        {
            return protocol_error("nonminimal payload length");
        }
        // Negotiated RSV bits may appear on the first frame of a data message only.
        let rsv_allowed = header.rsv == 0
            || (matches!(header.opcode, OP_TEXT | OP_BINARY)
                && (header.rsv & !self.negotiated_rsv.bits()) == 0);
        if !rsv_allowed {
            return protocol_error("reserved bits are set");
        }
        match header.opcode {
            OP_CONTINUATION if self.partial.is_none() => {
                return protocol_error("continuation frame without a message to continue");
            }
            OP_TEXT | OP_BINARY if self.partial.is_some() => {
                return protocol_error("new message before the previous one ended");
            }
            OP_CONTINUATION | OP_TEXT | OP_BINARY | OP_CLOSE | OP_PING | OP_PONG => {}
            _ => return protocol_error("reserved opcode"),
        }
        match (self.role, header.mask.is_some()) {
            (WebSocketRole::Server, false) => {
                return protocol_error("client frames must be masked");
            }
            (WebSocketRole::Client, true) => {
                return protocol_error("server frames must not be masked");
            }
            _ => {}
        }
        if header.opcode & 0x8 != 0 {
            if !header.fin {
                return protocol_error("fragmented control frame");
            }
            if header.length > MAX_CONTROL_PAYLOAD as u64 {
                return protocol_error("control frame payload longer than 125 bytes");
            }
            return Ok(());
        }
        // The whole frame must fit in the read buffer, and the whole message in the limit.
        let received = self
            .partial
            .as_ref()
            .map_or(0, |partial| partial.payload.len());
        let room =
            (self.max_size.saturating_sub(header.size)).min(self.max_size.saturating_sub(received));
        if header.length > room as u64 {
            return Err((CloseCode::MESSAGE_TOO_BIG, Cow::Borrowed("message too big")));
        }
        Ok(())
    }

    fn frame(&mut self, header: Header, buf: &mut BytesMut) -> Result<Package, Violation> {
        let length = header.length as usize;
        let opcode = header.opcode;
        let rsv = header.rsv;
        let transformed = rsv != 0 || !self.pipeline.is_empty();
        if let Some(mask) = header.mask {
            apply_mask(&mut buf[..length], mask);
        }

        match opcode {
            OP_PING => Ok(Package::Ping(buf.split_to(length).freeze())),
            OP_PONG => {
                let payload = if length == 0 {
                    Bytes::new()
                } else {
                    buf.split_to(length).freeze()
                };
                Ok(Package::Pong(payload))
            }
            OP_CLOSE => {
                let frame = parse_close(&buf[..length]);
                buf.advance(length);
                self.done = true;
                frame.map(Package::Close)
            }
            OP_CONTINUATION => {
                let partial = self.partial.as_mut().expect("checked by `check`");
                partial.payload.extend_from_slice(&buf[..length]);
                buf.advance(length);
                if !header.fin {
                    partial.check_text()?;
                    return Ok(Package::Fragment);
                }

                // Finishing a text message already validates the entire joined string.
                let partial = self.partial.take().expect("checked by `check`");
                self.finish(partial.opcode, partial.payload, partial.rsv)
                    .map(Package::Message)
            }
            OP_TEXT if header.fin && !transformed && length < buf.len() => {
                // A pipelined text message needs its own string. Skip sharing the read buffer.
                let text = std::str::from_utf8(&buf[..length]).map(str::to_owned);
                buf.advance(length);
                Ok(Package::Message(Message::Text(
                    text.map_err(|_| invalid_text())?,
                )))
            }
            _ => {
                // Splitting off the entire payload would share its allocation with an empty reader.
                let payload = if buf.len() == length {
                    std::mem::take(buf)
                } else {
                    buf.split_to(length)
                };

                if header.fin {
                    return self.finish(opcode, payload, rsv).map(Package::Message);
                }

                let mut partial = Partial {
                    opcode,
                    payload,
                    valid: 0,
                    rsv,
                    transformed,
                };
                partial.check_text()?;
                self.partial = Some(partial);
                Ok(Package::Fragment)
            }
        }
    }

    /// Turns the complete payload of a message into the message, running negotiated extensions or
    /// per-message decompression first.
    fn finish(&mut self, opcode: u8, mut payload: BytesMut, rsv: u8) -> Result<Message, Violation> {
        if !self.pipeline.is_empty() {
            let kind = if opcode == OP_TEXT {
                MessageKind::Text
            } else {
                MessageKind::Binary
            };
            decode_inbound(
                &mut self.pipeline,
                kind,
                RsvBits::from_header(rsv),
                &mut payload,
                self.max_size,
            )?;
            return message(opcode, payload);
        }

        if rsv == 0 {
            return message(opcode, payload);
        }

        let decoder = self.deflate.as_mut().expect("checked by `check`");
        match decoder.decode(&payload, self.max_size) {
            Ok(data) => decoded_message(opcode, data),
            Err(DecodeError::TooBig) => {
                Err((CloseCode::MESSAGE_TOO_BIG, Cow::Borrowed("message too big")))
            }
            Err(DecodeError::Corrupt) => Err((
                CloseCode::INVALID_PAYLOAD,
                Cow::Borrowed("invalid compressed data"),
            )),
        }
    }

    fn fail(&mut self, (code, why): Violation) -> WebSocketPackage {
        self.done = true;
        self.partial = None;
        WebSocketPackage(Package::Violation(code, why))
    }
}

impl PipelineFilter for FrameFilter {
    type Package = WebSocketPackage;

    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<WebSocketPackage>, ProtocolError> {
        if self.done {
            buf.clear();
            return Ok(None);
        }
        let Some(header) = Header::parse(buf) else {
            return Ok(None);
        };
        if let Err(violation) = self.check(&header) {
            return Ok(Some(self.fail(violation)));
        }

        // `check` bounded the length by the maximum size.
        if buf.len() < header.size + header.length as usize {
            return Ok(None);
        }

        buf.advance(header.size);
        match self.frame(header, buf) {
            Ok(package) => Ok(Some(WebSocketPackage(package))),
            Err(violation) => Ok(Some(self.fail(violation))),
        }
    }
}

impl Partial {
    /// Checks the text received so far, so that invalid UTF-8 fails as soon as it arrives rather
    /// than when the message ends.
    fn check_text(&mut self) -> Result<(), Violation> {
        if self.opcode != OP_TEXT || self.transformed {
            return Ok(());
        }
        match std::str::from_utf8(&self.payload[self.valid..]) {
            Ok(_) => self.valid = self.payload.len(),
            // A character cut off at the end may be completed by the next fragment.
            Err(error) if error.error_len().is_none() => self.valid += error.valid_up_to(),
            Err(_) => return Err(invalid_text()),
        }
        Ok(())
    }
}

fn message(opcode: u8, payload: BytesMut) -> Result<Message, Violation> {
    if opcode == OP_BINARY {
        return Ok(Message::Binary(payload.freeze()));
    }

    // Reuse the read allocation, but avoid keeping a large batch for a small final message.
    let mut text = Vec::from(payload);
    if text.capacity() / 2 > text.len() + MAX_HEADER_SIZE {
        text.shrink_to_fit();
    }

    String::from_utf8(text)
        .map(Message::Text)
        .map_err(|_| invalid_text())
}

/// Like [`message`], for a decompressed payload.
fn decoded_message(opcode: u8, data: Vec<u8>) -> Result<Message, Violation> {
    if opcode == OP_BINARY {
        return Ok(Message::Binary(Bytes::from(data)));
    }
    String::from_utf8(data)
        .map(Message::Text)
        .map_err(|_| invalid_text())
}

fn parse_close(payload: &[u8]) -> Result<Option<CloseFrame>, Violation> {
    match *payload {
        [] => Ok(None),
        [_] => Err((
            CloseCode::PROTOCOL_ERROR,
            Cow::Borrowed("close frame with a one-byte payload"),
        )),
        [high, low, ref reason @ ..] => {
            let code = CloseCode::new(u16::from_be_bytes([high, low]));
            if !code.is_allowed() {
                return Err((
                    CloseCode::PROTOCOL_ERROR,
                    Cow::Borrowed("invalid close code"),
                ));
            }
            let reason = std::str::from_utf8(reason).map_err(|_| {
                (
                    CloseCode::INVALID_PAYLOAD,
                    Cow::Borrowed("close reason is not valid UTF-8"),
                )
            })?;
            Ok(Some(CloseFrame {
                code,
                reason: reason.to_owned(),
            }))
        }
    }
}

struct Header {
    fin: bool,
    rsv: u8,
    opcode: u8,
    mask: Option<[u8; 4]>,
    length_code: u8,
    length: u64,
    /// Length of the header itself.
    size: usize,
}

impl Header {
    /// Parses the frame header at the start of `buf`, or returns `None` when it is incomplete.
    fn parse(buf: &[u8]) -> Option<Self> {
        let [first, second, ..] = *buf else {
            return None;
        };
        let length_code = second & 0x7F;
        let (length, mut size) = match length_code {
            126 => (
                u64::from(u16::from_be_bytes(buf.get(2..4)?.try_into().ok()?)),
                4,
            ),
            127 => (u64::from_be_bytes(buf.get(2..10)?.try_into().ok()?), 10),
            length => (u64::from(length), 2),
        };
        let mask = if second & 0x80 != 0 {
            let key = buf.get(size..size + 4)?.try_into().ok()?;
            size += 4;
            Some(key)
        } else {
            None
        };
        Some(Self {
            fin: first & 0x80 != 0,
            rsv: first & 0x70,
            opcode: first & 0x0F,
            mask,
            length_code,
            length,
            size,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::{FIN, encode_header};

    const MASK: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];

    /// A frame as a client sends it: masked.
    fn client_frame(first: u8, payload: &[u8]) -> Vec<u8> {
        let mut header = [0; MAX_HEADER_SIZE];
        let size = encode_header(first, payload.len(), Some(MASK), &mut header);
        let mut frame = header[..size].to_vec();
        let start = frame.len();
        frame.extend_from_slice(payload);
        apply_mask(&mut frame[start..], MASK);
        frame
    }

    /// Runs frames through the server filter and returns its message and control packages.
    fn read(frames: &[Vec<u8>], max_size: usize) -> Vec<Package> {
        let mut filter = FrameFilter::new(Role::Server, max_size, None);
        let mut buf = BytesMut::new();
        let mut packages = Vec::new();
        for frame in frames {
            buf.extend_from_slice(frame);
            while let Some(package) = filter.filter(&mut buf).unwrap() {
                if !matches!(package.0, Package::Fragment) {
                    packages.push(package.0);
                }
            }
        }
        packages
    }

    fn violation(frames: &[Vec<u8>]) -> CloseCode {
        match read(frames, 1024).pop() {
            Some(Package::Violation(code, _)) => code,
            _ => panic!("no violation"),
        }
    }

    fn text(package: &Package) -> &str {
        match package {
            Package::Message(Message::Text(text)) => text,
            _ => panic!("not a text message"),
        }
    }

    #[tokio::test]
    async fn fragmented_message_budget_excludes_previous_frame_headers() {
        use supersocket_connection::{PackageReader, ReadOptions};

        for role in [Role::Server, Role::Client] {
            let mut wire = Vec::new();
            for index in 0..8 {
                let first = match index {
                    0 => OP_BINARY,
                    7 => FIN | OP_CONTINUATION,
                    _ => OP_CONTINUATION,
                };
                let mut frame = client_frame(first, b"abcd");
                if role == Role::Client {
                    frame = vec![first, 4, b'a', b'b', b'c', b'd'];
                }
                wire.extend(frame);
            }
            let mut reader = PackageReader::new(
                wire.as_slice(),
                Box::new(FrameFilter::new(role, 32, None)),
                ReadOptions {
                    max_package_length: 32,
                    receive_buffer_size: 1,
                },
            );
            let mut messages = Vec::new();
            let mut fragments = 0;
            while let Some(package) = reader.next().await.unwrap() {
                match package.0 {
                    Package::Message(message) => messages.push(message),
                    Package::Fragment => fragments += 1,
                    _ => panic!("unexpected control package"),
                }
            }
            assert_eq!(fragments, 7);
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].as_bytes(), b"abcdabcdabcdabcdabcdabcdabcdabcd");
        }
    }

    #[test]
    fn unmasks_messages_and_waits_for_whole_frames() {
        let frame = client_frame(0x81, b"Hello");
        let mut filter = FrameFilter::new(Role::Server, 1024, None);
        let mut buf = BytesMut::from(&frame[..4]);
        assert!(filter.filter(&mut buf).unwrap().is_none());
        buf.extend_from_slice(&frame[4..]);
        let package = filter.filter(&mut buf).unwrap().unwrap();
        assert_eq!(text(&package.0), "Hello");
        assert!(buf.is_empty());
    }

    #[test]
    fn a_complete_text_frame_reuses_its_read_buffer() {
        let mut filter = FrameFilter::new(Role::Server, 1024, None);
        let frame = client_frame(FIN | OP_TEXT, "héllo".as_bytes());
        let mut buf = BytesMut::from(frame.as_slice());
        let allocation = buf.as_ptr();

        let package = filter.filter(&mut buf).unwrap().unwrap();

        assert_eq!(text(&package.0), "héllo");
        assert_eq!(text(&package.0).as_ptr(), allocation);
        assert!(buf.is_empty());
    }

    #[test]
    fn pipelined_messages_preserve_the_next_masked_frame() {
        let mut filter = FrameFilter::new(Role::Server, 1024, None);
        let first = client_frame(FIN | OP_TEXT, b"first");
        let second = client_frame(FIN | OP_BINARY, b"second");
        let mut buf = BytesMut::from(first.as_slice());
        buf.extend_from_slice(&second);

        let package = filter.filter(&mut buf).unwrap().unwrap();

        assert_eq!(text(&package.0), "first");
        assert_eq!(&buf[..], second);

        let next = filter.filter(&mut buf).unwrap().unwrap();

        assert!(matches!(next.0, Package::Message(Message::Binary(data)) if data == "second"));
        assert!(buf.is_empty());
    }

    #[test]
    fn a_small_trailing_text_message_does_not_retain_a_large_batch() {
        let mut filter = FrameFilter::new(Role::Server, 128 * 1024, None);
        let first = client_frame(FIN | OP_TEXT, &vec![b'a'; 64 * 1024]);
        let mut buf = BytesMut::from(first.as_slice());
        buf.extend_from_slice(&client_frame(FIN | OP_TEXT, b"end"));

        let first = filter.filter(&mut buf).unwrap().unwrap();
        assert_eq!(text(&first.0).len(), 64 * 1024);
        drop(first);

        let next = filter.filter(&mut buf).unwrap().unwrap();
        let Package::Message(Message::Text(text)) = next.0 else {
            panic!("expected trailing text");
        };

        assert_eq!(text, "end");
        assert!(text.capacity() < 1024);
    }

    #[test]
    fn joins_fragments_around_control_frames() {
        // "Hello" with "é" split between two fragments, and a ping in between.
        let packages = read(
            &[
                client_frame(0x01, b"He"),
                client_frame(0x00, &[b'l', b'l', b'o', 0xC3]),
                client_frame(0x89, b"ping"),
                client_frame(0x80, &[0xA9]),
                client_frame(0x82, &[1, 2, 3]),
            ],
            1024,
        );
        assert!(matches!(&packages[0], Package::Ping(payload) if payload == "ping"));
        assert_eq!(text(&packages[1]), "Helloé");
        assert!(
            matches!(&packages[2], Package::Message(Message::Binary(data)) if data[..] == [1, 2, 3])
        );
    }

    #[test]
    fn rejects_broken_frames() {
        let protocol = CloseCode::PROTOCOL_ERROR;
        // Not masked.
        assert_eq!(violation(&[vec![0x81, 0x01, b'a']]), protocol);
        // Reserved bits and reserved opcodes.
        assert_eq!(violation(&[client_frame(0xC1, b"a")]), protocol);
        assert_eq!(violation(&[client_frame(0x83, b"a")]), protocol);
        // Fragmented or long control frames.
        assert_eq!(violation(&[client_frame(0x09, b"a")]), protocol);
        assert_eq!(violation(&[client_frame(0x89, &[0; 126])]), protocol);
        // Continuations without a message, and new messages inside one.
        assert_eq!(violation(&[client_frame(0x80, b"a")]), protocol);
        assert_eq!(
            violation(&[client_frame(0x01, b"a"), client_frame(0x81, b"b")]),
            protocol
        );
    }

    #[test]
    fn rejects_nonminimal_frame_lengths() {
        for role in [Role::Server, Role::Client] {
            for (code, lengths) in [(126, &[0u64, 125][..]), (127, &[0, 125, 126, 65535][..])] {
                for &length in lengths {
                    let masked = role == Role::Server;
                    let mut buf = BytesMut::from(
                        &[
                            0x82,
                            code | if masked {
                                0x80
                            } else {
                                0
                            },
                        ][..],
                    );
                    if code == 126 {
                        buf.extend_from_slice(&(length as u16).to_be_bytes());
                    } else {
                        buf.extend_from_slice(&length.to_be_bytes());
                    }
                    if masked {
                        buf.extend_from_slice(&MASK);
                    }
                    let mut filter = FrameFilter::new(role, 1024 * 1024, None);
                    let package = filter.filter(&mut buf).unwrap();
                    assert!(
                        matches!(
                            package,
                            Some(WebSocketPackage(Package::Violation(
                                CloseCode::PROTOCOL_ERROR,
                                _
                            )))
                        ),
                        "{role:?}: length {length} encoded with {code} must fail before its payload arrives"
                    );
                }
            }
        }
    }

    #[test]
    fn accepts_minimal_frame_length_boundaries() {
        for role in [Role::Server, Role::Client] {
            for length in [0, 125, 126, 65535, 65536] {
                let payload = vec![42; length];
                let frame = match role {
                    Role::Server => client_frame(0x82, &payload),
                    Role::Client => {
                        let mut header = [0; MAX_HEADER_SIZE];
                        let size = encode_header(FIN | OP_BINARY, length, None, &mut header);
                        [header[..size].to_vec(), payload.clone()].concat()
                    }
                };
                let mut filter = FrameFilter::new(role, 1024 * 1024, None);
                let mut buf = BytesMut::from(frame.as_slice());
                let package = filter.filter(&mut buf).unwrap().unwrap();
                assert!(
                    matches!(package.0, Package::Message(Message::Binary(data)) if data == payload)
                );
                assert!(buf.is_empty());
            }
        }
    }

    #[test]
    fn invalid_text_fails_as_soon_as_it_arrives() {
        // The first fragment already holds a byte that can never start a character.
        let packages = read(&[client_frame(0x01, &[b'a', 0xFF])], 1024);
        assert!(matches!(
            packages[..],
            [Package::Violation(CloseCode::INVALID_PAYLOAD, _)]
        ));
        // A character cut off at the end of the message.
        assert_eq!(
            violation(&[client_frame(0x81, &[b'a', 0xC3])]),
            CloseCode::INVALID_PAYLOAD
        );

        // Neither a following frame nor a final continuation may hide incomplete UTF-8.
        let invalid = client_frame(FIN | OP_TEXT, &[0xC3]);
        let following = client_frame(FIN | OP_TEXT, b"ignored");
        assert_eq!(
            violation(&[[invalid, following].concat()]),
            CloseCode::INVALID_PAYLOAD
        );
        assert_eq!(
            violation(&[
                client_frame(OP_TEXT, b"start"),
                client_frame(FIN | OP_CONTINUATION, &[0xC3]),
            ]),
            CloseCode::INVALID_PAYLOAD
        );
    }

    #[test]
    fn enforces_the_maximum_size_from_the_header() {
        // The header alone tells that the frame is too big; its payload never needs to arrive.
        let header = client_frame(0x82, &[0; 100])[..8].to_vec();
        assert!(matches!(
            read(&[header], 64)[..],
            [Package::Violation(CloseCode::MESSAGE_TOO_BIG, _)]
        ));
        // Fragments that are small on their own but too big together.
        assert!(matches!(
            read(
                &[client_frame(0x02, &[0; 40]), client_frame(0x00, &[0; 40])],
                64
            )[..],
            [Package::Violation(CloseCode::MESSAGE_TOO_BIG, _)]
        ));
    }

    #[test]
    fn reads_close_frames_and_ignores_what_follows() {
        let packages = read(
            &[
                client_frame(0x88, b"\x03\xe8bye"),
                client_frame(0x81, b"late"),
            ],
            1024,
        );
        assert!(matches!(
            &packages[..],
            [Package::Close(Some(CloseFrame { code: CloseCode::NORMAL, reason }))] if reason == "bye"
        ));
        assert!(matches!(
            read(&[client_frame(0x88, b"")], 1024)[..],
            [Package::Close(None)]
        ));
        assert_eq!(
            violation(&[client_frame(0x88, b"\x03")]),
            CloseCode::PROTOCOL_ERROR
        );
        assert_eq!(
            violation(&[client_frame(0x88, b"\x03\xed")]),
            CloseCode::PROTOCOL_ERROR
        );
        assert_eq!(
            violation(&[client_frame(0x88, b"\x03\xe8\xff")]),
            CloseCode::INVALID_PAYLOAD
        );
    }

    #[test]
    fn head_filter_switches_to_frames() {
        let mut filter: BoxFilter<WebSocketPackage> =
            Box::new(HeadFilter::new(Role::Server, 1024, None));
        let mut buf = BytesMut::from(&b"GET / HTTP/1.1\r\nHost: a\r\n\r\n"[..]);
        buf.extend_from_slice(&client_frame(0x81, b"early"));
        let head = filter.filter(&mut buf).unwrap().unwrap();
        assert!(matches!(head.0, Package::Handshake(Ok(_))));
        let mut filter = filter.next_filter().expect("switches to the frame filter");
        let package = filter.filter(&mut buf).unwrap().unwrap();
        assert_eq!(text(&package.0), "early");
    }

    #[test]
    fn head_filter_limits_the_head() {
        let mut filter = HeadFilter::new(Role::Server, 1024 * 1024, None);
        let mut buf = BytesMut::from(&[b'x'; MAX_HEAD_SIZE + 1][..]);
        let package = filter.filter(&mut buf).unwrap().unwrap();
        assert!(matches!(
            package.0,
            Package::Handshake(Err(HeadError::TooLarge))
        ));
        assert!(filter.next_filter().is_none());

        // A smaller maximum size limits the head too.
        let mut filter = HeadFilter::new(Role::Server, 1024, None);
        let mut buf = BytesMut::from(&[b'x'; 1025][..]);
        let package = filter.filter(&mut buf).unwrap().unwrap();
        assert!(matches!(
            package.0,
            Package::Handshake(Err(HeadError::TooLarge))
        ));
    }

    #[test]
    fn head_filter_limits_complete_heads_for_both_roles() {
        for role in [Role::Server, Role::Client] {
            for max_size in [1024, 1024 * 1024] {
                let limit = MAX_HEAD_SIZE.min(max_size);
                let start = match role {
                    Role::Server => "GET / HTTP/1.1\r\nX-Pad: ",
                    Role::Client => "HTTP/1.1 101 Switching Protocols\r\nX-Pad: ",
                };
                for split in [false, true] {
                    let head =
                        format!("{start}{}\r\n\r\n", "a".repeat(limit + 1 - start.len() - 4));
                    let mut filter = HeadFilter::new(role, max_size, None);
                    let mut buf = BytesMut::new();
                    if split {
                        buf.extend_from_slice(&head.as_bytes()[..limit - 1]);
                        assert!(filter.filter(&mut buf).unwrap().is_none());
                        buf.extend_from_slice(&head.as_bytes()[limit - 1..]);
                    } else {
                        buf.extend_from_slice(head.as_bytes());
                    }
                    let package = filter.filter(&mut buf).unwrap().unwrap();
                    assert!(matches!(
                        package.0,
                        Package::Handshake(Err(HeadError::TooLarge))
                    ));
                    assert!(filter.next_filter().is_none());
                }

                // Exactly the limit is valid; following frame bytes do not count as head bytes.
                let head = format!("{start}{}\r\n\r\n", "a".repeat(limit - start.len() - 4));
                let following = match role {
                    Role::Server => client_frame(0x81, b"hello"),
                    Role::Client => b"\x81\x05hello".to_vec(),
                };
                let mut buf = BytesMut::from(head.as_bytes());
                buf.extend_from_slice(&following);
                let mut filter = HeadFilter::new(role, max_size, None);
                let package = filter.filter(&mut buf).unwrap().unwrap();
                assert!(matches!(package.0, Package::Handshake(Ok(_))));
                assert_eq!(&buf[..], following);
                let mut frames = filter.next_filter().unwrap();
                let package = frames.filter(&mut buf).unwrap().unwrap();
                assert_eq!(text(&package.0), "hello");
            }
        }
    }

    #[cfg(feature = "deflate")]
    mod compressed {
        use flate2::{Compress, Compression, FlushCompress};

        use super::*;
        use crate::{deflate::CompressionOptions, frame::RSV1, handshake::parse_head};

        /// "Hello", compressed as in RFC 7692 section 7.2.3.1.
        const HELLO: [u8; 7] = [0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00];

        /// A server's frame filter that negotiated compression with a client.
        fn negotiated_filter(max_size: usize) -> FrameFilter {
            let head = parse_head(
                b"GET / HTTP/1.1\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n",
            )
            .unwrap();
            let accepted = deflate::negotiate(Role::Server, &head, CompressionOptions::default())
                .unwrap()
                .unwrap();
            FrameFilter::new(Role::Server, max_size, Some(accepted.decoder()))
        }

        fn compress(data: &[u8]) -> Vec<u8> {
            let mut compressor = Compress::new(Compression::default(), false);
            let mut out = Vec::with_capacity(data.len() + 64);
            compressor
                .compress_vec(data, &mut out, FlushCompress::Sync)
                .unwrap();
            assert!(out.ends_with(&[0, 0, 0xff, 0xff]));
            out.truncate(out.len() - 4);
            out
        }

        fn read_with(filter: &mut FrameFilter, frames: &[Vec<u8>]) -> Vec<Package> {
            let mut buf = BytesMut::new();
            let mut packages = Vec::new();
            for frame in frames {
                buf.extend_from_slice(frame);
                while let Some(package) = filter.filter(&mut buf).unwrap() {
                    if !matches!(package.0, Package::Fragment) {
                        packages.push(package.0);
                    }
                }
            }
            packages
        }

        #[test]
        fn compressed_messages_are_decompressed_whole_or_in_fragments() {
            let mut filter = negotiated_filter(1024);
            let packages = read_with(
                &mut filter,
                &[
                    client_frame(FIN | RSV1 | OP_TEXT, &HELLO),
                    client_frame(FIN | RSV1 | OP_BINARY, &HELLO),
                    client_frame(RSV1 | OP_TEXT, &HELLO[..3]),
                    client_frame(OP_CONTINUATION, &HELLO[3..5]),
                    client_frame(FIN | OP_CONTINUATION, &HELLO[5..]),
                    client_frame(FIN | OP_TEXT, b"plain"),
                ],
            );
            assert_eq!(packages.len(), 4, "{}", packages.len());
            assert_eq!(text(&packages[0]), "Hello");
            assert!(
                matches!(&packages[1], Package::Message(Message::Binary(data)) if &data[..] == b"Hello")
            );
            assert_eq!(text(&packages[2]), "Hello");
            assert_eq!(text(&packages[3]), "plain");
        }

        #[test]
        fn rsv1_is_only_allowed_where_compression_was_negotiated() {
            let violation = |filter: &mut FrameFilter, frame: Vec<u8>| match read_with(
                filter,
                &[frame],
            )
            .pop()
            {
                Some(Package::Violation(code, _)) => code,
                other => panic!("no violation: {:?}", other.map(|_| ())),
            };
            // Without the extension.
            let mut plain = FrameFilter::new(Role::Server, 1024, None);
            assert_eq!(
                violation(&mut plain, client_frame(FIN | RSV1 | OP_TEXT, &HELLO)),
                CloseCode::PROTOCOL_ERROR
            );
            // On a continuation frame.
            let mut filter = negotiated_filter(1024);
            assert!(
                read_with(&mut filter, &[client_frame(RSV1 | OP_TEXT, &HELLO[..3])]).is_empty()
            );
            assert_eq!(
                violation(
                    &mut filter,
                    client_frame(FIN | RSV1 | OP_CONTINUATION, &HELLO[3..])
                ),
                CloseCode::PROTOCOL_ERROR
            );
            // On a control frame.
            assert_eq!(
                violation(
                    &mut negotiated_filter(1024),
                    client_frame(FIN | RSV1 | OP_PING, b"")
                ),
                CloseCode::PROTOCOL_ERROR
            );
            // RSV2 and RSV3 stay reserved.
            assert_eq!(
                violation(
                    &mut negotiated_filter(1024),
                    client_frame(FIN | 0x20 | OP_TEXT, &HELLO)
                ),
                CloseCode::PROTOCOL_ERROR
            );
        }

        #[test]
        fn decompressed_messages_are_checked_like_plain_ones() {
            let mut filter = negotiated_filter(1024);
            let invalid = compress(&[0x80, 0xff]);
            match read_with(&mut filter, &[client_frame(FIN | RSV1 | OP_TEXT, &invalid)]).pop() {
                Some(Package::Violation(code, _)) => assert_eq!(code, CloseCode::INVALID_PAYLOAD),
                _ => panic!("invalid text was accepted"),
            }
            let mut filter = negotiated_filter(1024);
            match read_with(
                &mut filter,
                &[client_frame(FIN | RSV1 | OP_BINARY, &[0xff; 8])],
            )
            .pop()
            {
                Some(Package::Violation(code, _)) => assert_eq!(code, CloseCode::INVALID_PAYLOAD),
                _ => panic!("garbage was accepted"),
            }
            // A small frame that inflates beyond the limit.
            let mut filter = negotiated_filter(1024);
            let bomb = compress(&[0; 4096]);
            assert!(bomb.len() < 128);
            match read_with(&mut filter, &[client_frame(FIN | RSV1 | OP_BINARY, &bomb)]).pop() {
                Some(Package::Violation(code, _)) => assert_eq!(code, CloseCode::MESSAGE_TOO_BIG),
                _ => panic!("an oversized message was accepted"),
            }
            // Exactly the limit is fine.
            let mut filter = negotiated_filter(4096);
            match read_with(&mut filter, &[client_frame(FIN | RSV1 | OP_BINARY, &bomb)]).pop() {
                Some(Package::Message(Message::Binary(data))) => assert_eq!(data.len(), 4096),
                _ => panic!("a message at the limit was refused"),
            }
        }
    }
}
