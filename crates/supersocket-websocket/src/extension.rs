//! Server-side WebSocket extension negotiation and per-connection message transforms, RFC 6455
//! sections 5.8 and 9.1.

use std::{
    borrow::Cow,
    fmt, io,
    ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, Sub},
    sync::{Arc, Mutex, PoisonError},
};

use bytes::{Bytes, BytesMut};
use supersocket_connection::catch_panic_sync;
use supersocket_proto::ProtocolError;

#[cfg(feature = "deflate")]
use crate::deflate::{self, Accepted, DecodeError, Decoder, StepEncoder};
use crate::{
    CloseCode, MessageKind,
    deflate::Setup,
    frame::{FIN, OP_TEXT, RSV_MASK, RSV1, RSV2, RSV3},
    handshake::Head,
};

/// Reserved frame header bits (`RSV1`, `RSV2`, `RSV3`) owned or set by a WebSocket extension,
/// RFC 6455 section 5.2.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct RsvBits(u8);

impl RsvBits {
    /// No reserved bits (`0x00`).
    pub const NONE: Self = Self(0);
    /// The `RSV1` bit (`0x40`), used by `permessage-deflate` (RFC 7692).
    pub const RSV1: Self = Self(RSV1);
    /// The `RSV2` bit (`0x20`).
    pub const RSV2: Self = Self(RSV2);
    /// The `RSV3` bit (`0x10`).
    pub const RSV3: Self = Self(RSV3);

    /// Whether no reserved bits are set.
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Whether every bit in `other` is also set in `self`.
    pub const fn contains(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }

    /// Whether `self` and `other` share at least one reserved bit.
    pub const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    /// Returns the union of `self` and `other`.
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Returns the bits in `self` that are not in `other`.
    pub const fn difference(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    pub(crate) const fn bits(self) -> u8 {
        self.0
    }

    pub(crate) const fn from_header(first: u8) -> Self {
        Self(first & RSV_MASK)
    }
}

impl BitOr for RsvBits {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        self.union(rhs)
    }
}

impl BitOrAssign for RsvBits {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

impl BitAnd for RsvBits {
    type Output = Self;

    fn bitand(self, rhs: Self) -> Self {
        Self(self.0 & rhs.0)
    }
}

impl BitAndAssign for RsvBits {
    fn bitand_assign(&mut self, rhs: Self) {
        self.0 &= rhs.0;
    }
}

impl Sub for RsvBits {
    type Output = Self;

    fn sub(self, rhs: Self) -> Self {
        self.difference(rhs)
    }
}

/// One parameter of a `Sec-WebSocket-Extensions` offer, either a flag (`name`) or `name=value`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtensionParam<'a> {
    name: &'a str,
    value: Option<&'a str>,
}

impl<'a> ExtensionParam<'a> {
    /// The parameter token.
    pub fn name(&self) -> &'a str {
        self.name
    }

    /// The unquoted parameter value, or `None` when the parameter has no `=value`.
    pub fn value(&self) -> Option<&'a str> {
        self.value
    }
}

/// One client offer from a `Sec-WebSocket-Extensions` header field, passed to
/// [`WebSocketExtensionFactory::negotiate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtensionOffer<'a> {
    name: &'a str,
    params: &'a [ExtensionParam<'a>],
}

impl<'a> ExtensionOffer<'a> {
    /// The extension token offered by the client.
    pub fn name(&self) -> &'a str {
        self.name
    }

    /// Every parameter of this offer, in the order received.
    pub fn params(&self) -> &'a [ExtensionParam<'a>] {
        self.params
    }

    /// Looks up the first parameter named `name` (ignoring ASCII case): returns `None` when
    /// absent, `Some(None)` for a bare flag, and `Some(Some(value))` for `name=value`.
    pub fn param(&self, name: &str) -> Option<Option<&'a str>> {
        self.params
            .iter()
            .find(|param| param.name.eq_ignore_ascii_case(name))
            .map(|param| param.value)
    }
}

/// Why a [`WebSocketExtension`] rejected an inbound or outbound message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionError {
    code: CloseCode,
    reason: Cow<'static, str>,
}

impl ExtensionError {
    /// Creates an error with `code` and `reason`. Codes forbidden on the wire
    /// become [`CloseCode::PROTOCOL_ERROR`].
    pub fn new(code: CloseCode, reason: impl Into<Cow<'static, str>>) -> Self {
        Self {
            code: if code.is_allowed() {
                code
            } else {
                CloseCode::PROTOCOL_ERROR
            },
            reason: reason.into(),
        }
    }

    /// Creates a [`CloseCode::PROTOCOL_ERROR`] (`1002`) failure.
    pub fn protocol(reason: impl Into<Cow<'static, str>>) -> Self {
        Self::new(CloseCode::PROTOCOL_ERROR, reason)
    }

    /// Creates a [`CloseCode::INVALID_PAYLOAD`] (`1007`) failure.
    pub fn invalid_payload(reason: impl Into<Cow<'static, str>>) -> Self {
        Self::new(CloseCode::INVALID_PAYLOAD, reason)
    }

    /// Creates a [`CloseCode::MESSAGE_TOO_BIG`] (`1009`) failure.
    pub fn too_big() -> Self {
        Self::new(CloseCode::MESSAGE_TOO_BIG, "message too big")
    }

    /// The WebSocket close code associated with this error.
    pub fn code(&self) -> CloseCode {
        self.code
    }

    /// Human-readable description of the failure.
    pub fn reason(&self) -> &str {
        &self.reason
    }

    pub(crate) fn into_parts(self) -> (CloseCode, Cow<'static, str>) {
        (self.code, self.reason)
    }
}

impl fmt::Display for ExtensionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "WebSocket extension error ({}): {}",
            self.code, self.reason
        )
    }
}

impl std::error::Error for ExtensionError {}

impl From<ExtensionError> for io::Error {
    fn from(error: ExtensionError) -> Self {
        io::Error::new(io::ErrorKind::InvalidData, error)
    }
}

impl From<ExtensionError> for ProtocolError {
    fn from(error: ExtensionError) -> Self {
        ProtocolError::new(error.to_string())
    }
}

/// Per-connection WebSocket extension instance that transforms complete inbound and outbound
/// messages and declares which reserved frame bits it owns.
///
/// When multiple extensions are negotiated on one connection, outbound messages pass through
/// [`encode`](Self::encode) in the negotiated `Sec-WebSocket-Extensions` order, and inbound
/// messages pass through [`decode`](Self::decode) in reverse order after fragment reassembly.
pub trait WebSocketExtension: Send + 'static {
    /// Reserved frame header bits (`RSV1`, `RSV2`, `RSV3`) owned by this extension on the
    /// connection. Defaults to [`RsvBits::NONE`].
    fn rsv(&self) -> RsvBits {
        RsvBits::NONE
    }

    /// Transforms an inbound message payload in place after fragments have been joined.
    ///
    /// `rsv` contains the subset of [`self.rsv()`](Self::rsv) that was set on the message's first
    /// frame, and `max_size` is the connection's maximum message size in bytes.
    fn decode(
        &mut self,
        kind: MessageKind,
        rsv: RsvBits,
        payload: &mut BytesMut,
        max_size: usize,
    ) -> Result<(), ExtensionError>;

    /// Transforms an outbound message payload before framing and returns the subset of
    /// [`self.rsv()`](Self::rsv) to set on the message's first frame.
    fn encode(
        &mut self,
        kind: MessageKind,
        payload: &mut BytesMut,
    ) -> Result<RsvBits, ExtensionError>;
}

/// An accepted server-side extension negotiation returned by
/// [`WebSocketExtensionFactory::negotiate`].
pub struct NegotiatedExtension {
    pub(crate) extension: Box<dyn WebSocketExtension>,
    pub(crate) params: Vec<(String, Option<String>)>,
}

impl NegotiatedExtension {
    /// Accepts the client's offer with `extension` and no extra response parameters.
    pub fn new(extension: impl WebSocketExtension) -> Self {
        Self {
            extension: Box::new(extension),
            params: Vec::new(),
        }
    }

    /// Appends a bare flag parameter (`; name`) to this extension's `Sec-WebSocket-Extensions`
    /// response entry.
    pub fn flag(mut self, name: impl Into<String>) -> Self {
        self.params.push((name.into(), None));
        self
    }

    /// Appends a `name=value` parameter to this extension's `Sec-WebSocket-Extensions` response
    /// entry.
    pub fn param(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.params.push((name.into(), Some(value.into())));
        self
    }
}

impl fmt::Debug for NegotiatedExtension {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NegotiatedExtension")
            .field("rsv", &self.extension.rsv())
            .field("params", &self.params)
            .finish_non_exhaustive()
    }
}

/// Negotiates a server-side WebSocket extension during the opening HTTP handshake and creates a
/// per-connection [`WebSocketExtension`] when an offer is accepted.
///
/// Register factories on [`WebSocketBuilder::extension`](crate::WebSocketBuilder::extension).
pub trait WebSocketExtensionFactory: Send + Sync + 'static {
    /// The extension token matched against client `Sec-WebSocket-Extensions` offers, such as
    /// `"x-custom"`.
    fn name(&self) -> &str;

    /// Evaluates one matching client offer. Returning `None` declines this offer and lets the
    /// server try any subsequent fallback offer for the same extension.
    fn negotiate(&self, offer: &ExtensionOffer<'_>) -> Option<NegotiatedExtension>;
}

pub(crate) type SharedExtension = Arc<Mutex<Box<dyn WebSocketExtension>>>;

pub(crate) fn share_extension(extension: Box<dyn WebSocketExtension>) -> SharedExtension {
    Arc::new(Mutex::new(extension))
}

/// One inbound decoding step on a connection with custom extensions (or a standalone codec).
pub(crate) enum InboundStep {
    #[cfg(feature = "deflate")]
    Deflate(Decoder),
    Custom {
        rsv: RsvBits,
        extension: SharedExtension,
    },
}

/// One outbound encoding step on a connection with custom extensions (or a standalone codec).
pub(crate) enum OutboundStep {
    #[cfg(feature = "deflate")]
    Deflate(StepEncoder),
    Custom {
        rsv: RsvBits,
        extension: SharedExtension,
    },
}

/// Ordered outbound extension pipeline with a reusable scratch buffer.
#[derive(Default)]
pub(crate) struct OutboundSteps {
    steps: Vec<OutboundStep>,
    scratch: BytesMut,
}

const MAX_RETAINED_SCRATCH: usize = 64 * 1024;

impl OutboundSteps {
    pub(crate) fn new(steps: Vec<OutboundStep>) -> Self {
        Self {
            steps,
            scratch: BytesMut::new(),
        }
    }

    pub(crate) fn has_custom(&self) -> bool {
        self.steps
            .iter()
            .any(|step| matches!(step, OutboundStep::Custom { .. }))
    }

    /// Runs all outbound steps in negotiated order. When empty, borrows `payload` directly
    /// without touching `self.scratch`.
    pub(crate) fn encode<'a>(
        &'a mut self,
        opcode: u8,
        payload: &'a [u8],
        try_only: bool,
    ) -> io::Result<(RsvBits, &'a [u8])> {
        if self.steps.is_empty() {
            return Ok((RsvBits::NONE, payload));
        }

        self.scratch.clear();
        self.scratch.extend_from_slice(payload);
        let kind = if opcode == OP_TEXT {
            MessageKind::Text
        } else {
            MessageKind::Binary
        };
        let mut total_rsv = RsvBits::NONE;
        for step in &mut self.steps {
            match step {
                #[cfg(feature = "deflate")]
                OutboundStep::Deflate(encoder) => {
                    if encoder.encode(&mut self.scratch, try_only) {
                        total_rsv |= RsvBits::RSV1;
                    }
                }
                OutboundStep::Custom {
                    rsv: owned,
                    extension,
                } => {
                    let scratch = &mut self.scratch;
                    let outcome = catch_panic_sync(|| {
                        let mut guard = extension.lock().unwrap_or_else(PoisonError::into_inner);
                        guard.encode(kind, scratch)
                    });
                    let bits = match outcome {
                        Ok(Ok(bits)) => bits,
                        Ok(Err(error)) => return Err(error.into()),
                        Err(panic) => {
                            return Err(io::Error::other(format!(
                                "WebSocket extension panicked during encode: {panic}"
                            )));
                        }
                    };
                    if !owned.contains(bits) {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "WebSocket extension set unowned RSV bits",
                        ));
                    }

                    total_rsv |= bits;
                }
            }
        }

        #[cfg(not(feature = "deflate"))]
        let _ = try_only;

        Ok((total_rsv, &self.scratch))
    }

    pub(crate) fn trim_scratch(&mut self) {
        if self.scratch.capacity() > MAX_RETAINED_SCRATCH {
            self.scratch = BytesMut::new();
        }
    }
}

/// Per-session serialized outbound extension pipeline on `WebSocketState`.
pub(crate) struct OutboundPipeline {
    state: tokio::sync::Mutex<OutboundState>,
}

struct OutboundState {
    steps: OutboundSteps,
    /// Frame encoded before a cancelled `send_frame().await`, flushed first by the next send so
    /// stateful extensions stay synchronized with the peer.
    pending: Option<(u8, Bytes)>,
}

impl OutboundPipeline {
    pub(crate) fn new(steps: OutboundSteps) -> Self {
        Self {
            state: tokio::sync::Mutex::new(OutboundState {
                steps,
                pending: None,
            }),
        }
    }

    pub(crate) async fn send<S>(
        &self,
        session: &supersocket_server::Session<crate::WebSocketState<S>>,
        opcode: u8,
        payload: &[u8],
    ) -> io::Result<()> {
        let mut guard = self.state.lock().await;
        if let Some((first, data)) = guard.pending.as_ref() {
            crate::server::send_frame(session, *first, data).await?;
            guard.pending = None;
        }

        let (rsv, data) = guard.steps.encode(opcode, payload, false)?;
        let first = FIN | rsv.bits() | opcode;
        let frame_bytes = Bytes::copy_from_slice(data);
        guard.steps.trim_scratch();
        guard.pending = Some((first, frame_bytes));

        let (_, pending_bytes) = guard.pending.as_ref().expect("just stored");
        crate::server::send_frame(session, first, pending_bytes).await?;
        guard.pending = None;
        Ok(())
    }

    pub(crate) fn try_send<S>(
        &self,
        session: &supersocket_server::Session<crate::WebSocketState<S>>,
        opcode: u8,
        payload: &[u8],
    ) -> io::Result<()> {
        let Ok(mut guard) = self.state.try_lock() else {
            return Err(io::ErrorKind::WouldBlock.into());
        };
        if guard.pending.is_some() {
            return Err(io::ErrorKind::WouldBlock.into());
        }

        session.try_send_with(|buf| {
            let (rsv, data) = guard.steps.encode(opcode, payload, true)?;
            crate::frame::write_frame(FIN | rsv.bits() | opcode, data, None, buf);
            guard.steps.trim_scratch();
            Ok::<_, io::Error>(())
        })
    }
}

/// Runs `steps` in reverse negotiated order on a complete inbound message payload.
pub(crate) fn decode_inbound(
    steps: &mut [InboundStep],
    kind: MessageKind,
    frame_rsv: RsvBits,
    payload: &mut BytesMut,
    max_size: usize,
) -> Result<(), (CloseCode, Cow<'static, str>)> {
    for step in steps.iter_mut().rev() {
        match step {
            #[cfg(feature = "deflate")]
            InboundStep::Deflate(decoder) => {
                if !frame_rsv.contains(RsvBits::RSV1) {
                    continue;
                }

                match decoder.decode(payload, max_size) {
                    Ok(data) => {
                        *payload = BytesMut::from(data.as_slice());
                    }
                    Err(DecodeError::TooBig) => {
                        return Err((CloseCode::MESSAGE_TOO_BIG, Cow::Borrowed("message too big")));
                    }
                    Err(DecodeError::Corrupt) => {
                        return Err((
                            CloseCode::INVALID_PAYLOAD,
                            Cow::Borrowed("invalid compressed data"),
                        ));
                    }
                }
            }
            InboundStep::Custom {
                rsv: owned,
                extension,
            } => {
                let subset = frame_rsv & *owned;
                let outcome = catch_panic_sync(|| {
                    let mut guard = extension.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.decode(kind, subset, payload, max_size)
                });
                match outcome {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => return Err(error.into_parts()),
                    Err(_) => {
                        return Err((
                            CloseCode::INTERNAL_ERROR,
                            Cow::Borrowed("WebSocket extension panicked"),
                        ));
                    }
                }

                if payload.len() > max_size {
                    return Err((CloseCode::MESSAGE_TOO_BIG, Cow::Borrowed("message too big")));
                }
            }
        }
    }

    Ok(())
}

/// Outcome of negotiating server-side extensions from a client's opening HTTP request.
pub(crate) enum ServerExtensions {
    /// Zero extensions negotiated.
    None,
    /// Only built-in `permessage-deflate` was negotiated: keeps the lock-free fast path.
    #[cfg(feature = "deflate")]
    DeflateOnly(Accepted),
    /// At least one custom extension was negotiated (optionally composed with `permessage-deflate`).
    Pipeline {
        response: String,
        rsv: RsvBits,
        inbound: Vec<InboundStep>,
        outbound: OutboundPipeline,
    },
}

/// Negotiates extensions for a server handshake from `head`, preserving client offer order,
/// rejecting malformed `Sec-WebSocket-Extensions` ABNF, never negotiating unsolicited extensions,
/// and declining any offer whose RSV bits conflict with an already-accepted extension.
pub(crate) fn negotiate_server(
    head: &Head,
    deflate: Option<Setup>,
    factories: &[Arc<dyn WebSocketExtensionFactory>],
) -> Result<ServerExtensions, &'static str> {
    #[cfg(not(feature = "deflate"))]
    let _ = deflate;

    if factories.is_empty() {
        #[cfg(feature = "deflate")]
        if let Some(setup) = deflate {
            let offers = parse_offers(&head.headers)?;
            for offer in &offers {
                if let Some(accepted) = deflate::accept_offer(&offer.raw, &setup) {
                    return Ok(ServerExtensions::DeflateOnly(accepted));
                }
            }
        }

        return Ok(ServerExtensions::None);
    }

    let offers = parse_offers(&head.headers)?;
    if offers.is_empty() {
        return Ok(ServerExtensions::None);
    }

    let mut accepted_names: Vec<String> = Vec::new();
    let mut claimed_rsv = RsvBits::NONE;
    let mut responses: Vec<String> = Vec::new();
    let mut inbound: Vec<InboundStep> = Vec::new();
    let mut outbound: Vec<OutboundStep> = Vec::new();
    #[cfg(feature = "deflate")]
    let mut only_deflate: Option<Accepted> = None;
    let mut custom_count = 0usize;

    for offer in &offers {
        if accepted_names
            .iter()
            .any(|accepted| accepted.eq_ignore_ascii_case(&offer.name))
        {
            continue;
        }

        #[cfg(feature = "deflate")]
        if offer.name.eq_ignore_ascii_case("permessage-deflate") {
            let Some(setup) = deflate.as_ref() else {
                continue;
            };
            if claimed_rsv.intersects(RsvBits::RSV1) {
                continue;
            }
            let Some(accepted) = deflate::accept_offer(&offer.raw, setup) else {
                continue;
            };

            claimed_rsv |= RsvBits::RSV1;
            accepted_names.push(offer.name.clone());
            responses.push(accepted.response().to_owned());
            inbound.push(InboundStep::Deflate(accepted.decoder()));
            outbound.push(OutboundStep::Deflate(accepted.step_encoder()));
            only_deflate = Some(accepted);
            continue;
        }

        let borrowed_params: Vec<ExtensionParam<'_>> = offer
            .params
            .iter()
            .map(|(name, value)| ExtensionParam {
                name: name.as_str(),
                value: value.as_deref(),
            })
            .collect();
        let view = ExtensionOffer {
            name: &offer.name,
            params: &borrowed_params,
        };

        for factory in factories {
            if !factory.name().eq_ignore_ascii_case(&offer.name) {
                continue;
            }

            let negotiated = match catch_panic_sync(|| factory.negotiate(&view)) {
                Ok(Some(negotiated)) => negotiated,
                Ok(None) | Err(_) => continue,
            };
            let ext_rsv = negotiated.extension.rsv();
            if claimed_rsv.intersects(ext_rsv) {
                continue;
            }
            let Some(formatted) = format_response_entry(factory.name(), &negotiated.params) else {
                continue;
            };

            claimed_rsv |= ext_rsv;
            accepted_names.push(factory.name().to_owned());
            responses.push(formatted);
            let shared = share_extension(negotiated.extension);
            inbound.push(InboundStep::Custom {
                rsv: ext_rsv,
                extension: shared.clone(),
            });
            outbound.push(OutboundStep::Custom {
                rsv: ext_rsv,
                extension: shared,
            });
            custom_count += 1;
            break;
        }
    }

    if responses.is_empty() {
        return Ok(ServerExtensions::None);
    }
    #[cfg(feature = "deflate")]
    if custom_count == 0 {
        if let Some(accepted) = only_deflate {
            return Ok(ServerExtensions::DeflateOnly(accepted));
        }
    }
    #[cfg(not(feature = "deflate"))]
    let _ = custom_count;

    Ok(ServerExtensions::Pipeline {
        response: responses.join(", "),
        rsv: claimed_rsv,
        inbound,
        outbound: OutboundPipeline::new(OutboundSteps::new(outbound)),
    })
}

/// Whether `token` is a valid HTTP `token` (`1*tchar`) per RFC 6455 section 9.1 / RFC 9110.
pub(crate) fn is_token(token: &str) -> bool {
    !token.is_empty() && token.bytes().all(is_tchar)
}

const fn is_tchar(byte: u8) -> bool {
    matches!(
        byte,
        b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*' | b'+' | b'-' | b'.'
            | b'0'..=b'9' | b'A'..=b'Z' | b'^' | b'_' | b'`' | b'a'..=b'z' | b'|' | b'~'
    )
}

pub(crate) struct OwnedOffer {
    #[cfg_attr(not(feature = "deflate"), allow(dead_code))]
    pub(crate) raw: String,
    pub(crate) name: String,
    pub(crate) params: Vec<(String, Option<String>)>,
}

/// Parses all `Sec-WebSocket-Extensions` header lines according to RFC 6455 section 9.1 ABNF.
pub(crate) fn parse_offers(headers: &[(String, String)]) -> Result<Vec<OwnedOffer>, &'static str> {
    let mut offers = Vec::new();
    for (field, line) in headers {
        if !field.eq_ignore_ascii_case("Sec-WebSocket-Extensions") {
            continue;
        }

        for raw in split_unquoted(line, b',')? {
            let raw = raw.trim();
            if raw.is_empty() {
                continue;
            }

            let mut segments = split_unquoted(raw, b';')?.into_iter();
            let name = segments
                .next()
                .map(str::trim)
                .filter(|name| is_token(name))
                .ok_or("invalid Sec-WebSocket-Extensions token")?;
            let mut params = Vec::new();
            for segment in segments {
                let segment = segment.trim();
                if segment.is_empty() {
                    return Err("empty Sec-WebSocket-Extensions parameter");
                }

                match segment.split_once('=') {
                    None => {
                        if !is_token(segment) {
                            return Err("invalid Sec-WebSocket-Extensions parameter name");
                        }

                        params.push((segment.to_owned(), None));
                    }
                    Some((param_name, raw_value)) => {
                        let param_name = param_name.trim();
                        if !is_token(param_name) {
                            return Err("invalid Sec-WebSocket-Extensions parameter name");
                        }

                        let value = parse_param_value(raw_value.trim())?;
                        params.push((param_name.to_owned(), Some(value)));
                    }
                }
            }

            offers.push(OwnedOffer {
                raw: raw.to_owned(),
                name: name.to_owned(),
                params,
            });
        }
    }

    Ok(offers)
}

fn split_unquoted(input: &str, delimiter: u8) -> Result<Vec<&str>, &'static str> {
    let bytes = input.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut index = 0usize;
    let mut in_quotes = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if in_quotes {
            if byte == b'\\' {
                index += 1;
                if index >= bytes.len() {
                    return Err("unterminated escape in Sec-WebSocket-Extensions");
                }
            } else if byte == b'"' {
                in_quotes = false;
            }
        } else if byte == b'"' {
            in_quotes = true;
        } else if byte == delimiter {
            parts.push(&input[start..index]);
            start = index + 1;
        }
        index += 1;
    }

    if in_quotes {
        return Err("unclosed quote in Sec-WebSocket-Extensions");
    }

    parts.push(&input[start..]);
    Ok(parts)
}

fn parse_param_value(raw: &str) -> Result<String, &'static str> {
    if is_token(raw) {
        return Ok(raw.to_owned());
    }

    let Some(rest) = raw.strip_prefix('"') else {
        return Err("invalid Sec-WebSocket-Extensions parameter value");
    };
    let Some(inner) = rest.strip_suffix('"') else {
        return Err("invalid Sec-WebSocket-Extensions quoted value");
    };

    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            let escaped = chars
                .next()
                .ok_or("unterminated escape in Sec-WebSocket-Extensions")?;
            if escaped.is_control() && escaped != '\t' {
                return Err("invalid control character in Sec-WebSocket-Extensions");
            }
            out.push(escaped);
            continue;
        }
        if ch == '"' || (ch.is_control() && ch != '\t') {
            return Err("invalid quoted value in Sec-WebSocket-Extensions");
        }
        out.push(ch);
    }

    Ok(out)
}

pub(crate) fn format_response_entry(
    name: &str,
    params: &[(String, Option<String>)],
) -> Option<String> {
    if !is_token(name) {
        return None;
    }

    let mut entry = name.to_owned();
    for (param_name, param_value) in params {
        if !is_token(param_name) {
            return None;
        }

        entry.push_str("; ");
        entry.push_str(param_name);
        if let Some(value) = param_value {
            entry.push('=');
            if is_token(value) {
                entry.push_str(value);
            } else {
                if value.chars().any(|ch| ch.is_control() && ch != '\t') {
                    return None;
                }
                entry.push('"');
                for ch in value.chars() {
                    if ch == '"' || ch == '\\' {
                        entry.push('\\');
                    }
                    entry.push(ch);
                }
                entry.push('"');
            }
        }
    }

    Some(entry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WebSocketServer;

    struct DummyExt(RsvBits);

    impl WebSocketExtension for DummyExt {
        fn rsv(&self) -> RsvBits {
            self.0
        }

        fn decode(
            &mut self,
            _kind: MessageKind,
            _rsv: RsvBits,
            _payload: &mut BytesMut,
            _max_size: usize,
        ) -> Result<(), ExtensionError> {
            Ok(())
        }

        fn encode(
            &mut self,
            _kind: MessageKind,
            _payload: &mut BytesMut,
        ) -> Result<RsvBits, ExtensionError> {
            Ok(self.0)
        }
    }

    struct NamedFactory(&'static str);

    impl WebSocketExtensionFactory for NamedFactory {
        fn name(&self) -> &str {
            self.0
        }

        fn negotiate(&self, _offer: &ExtensionOffer<'_>) -> Option<NegotiatedExtension> {
            Some(NegotiatedExtension::new(DummyExt(RsvBits::NONE)))
        }
    }

    #[test]
    fn rsv_bits_enforce_mask_and_set_algebra() {
        let combined = RsvBits::RSV1 | RsvBits::RSV2;
        assert!(!combined.is_empty());
        assert!(combined.contains(RsvBits::RSV1));
        assert!(combined.contains(RsvBits::RSV2));
        assert!(!combined.contains(RsvBits::RSV3));
        assert!(combined.intersects(RsvBits::RSV2 | RsvBits::RSV3));
        assert_eq!(combined - RsvBits::RSV1, RsvBits::RSV2);
        assert_eq!(
            RsvBits::from_header(0xFF),
            RsvBits::RSV1 | RsvBits::RSV2 | RsvBits::RSV3
        );
    }

    #[test]
    fn parses_quoted_commas_semicolons_and_rejects_malformed_extension_headers() {
        let headers = vec![(
            "Sec-WebSocket-Extensions".into(),
            "x-quoted; filter=\"a,b;c=\\\"1\\\"\"; bare, x-next; n=2".into(),
        )];
        let offers = parse_offers(&headers).unwrap();
        assert_eq!(offers.len(), 2);
        assert_eq!(offers[0].name, "x-quoted");
        assert_eq!(
            offers[0].params,
            vec![
                ("filter".into(), Some("a,b;c=\"1\"".into())),
                ("bare".into(), None),
            ]
        );
        assert_eq!(offers[1].name, "x-next");
        assert_eq!(offers[1].params, vec![("n".into(), Some("2".into()))]);

        for bad in [
            "=missing",
            "x-foo; =1",
            "x-foo;",
            "x-foo; a=\"unterminated",
            "x-foo; a=\"1\"extra",
            "x foo; a=1",
        ] {
            let bad_headers = vec![("Sec-WebSocket-Extensions".into(), bad.into())];
            assert!(parse_offers(&bad_headers).is_err(), "{bad}");
        }
    }

    #[test]
    fn builder_rejects_invalid_extension_tokens_and_duplicate_deflate_factory() {
        for bad_name in ["", "bad name", "x,y", "x;y", "x\r\ny"] {
            assert!(matches!(
                WebSocketServer::builder()
                    .extension(NamedFactory(bad_name))
                    .build(),
                Err(supersocket_server::Error::InvalidOptions(_))
            ));
        }

        #[cfg(feature = "deflate")]
        assert!(matches!(
            WebSocketServer::builder()
                .compression(crate::CompressionOptions::default())
                .extension(NamedFactory("permessage-deflate"))
                .build(),
            Err(supersocket_server::Error::InvalidOptions(_))
        ));
    }
}
