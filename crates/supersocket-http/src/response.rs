use std::fmt::Write as _;

use bytes::{Bytes, BytesMut};
use supersocket_proto::{PackageEncoder, ProtocolError};

use crate::{HttpRequest, HttpVersion};

/// An HTTP response: a status, header fields and a body. Send it with
/// [`HttpSessionExt::respond`](crate::HttpSessionExt::respond) or encode it with
/// [`HttpEncoder`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Bytes,
    keep_alive: bool,
    explicit_connection: bool,
    head_only: bool,
    /// The body goes on until the connection closes: no `Content-Length`, for a stream.
    unbounded: bool,
}

impl HttpResponse {
    /// A response with `status` and no body.
    pub fn new(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Bytes::new(),
            keep_alive: true,
            explicit_connection: false,
            head_only: false,
            unbounded: false,
        }
    }

    /// A `200 OK` response with no body.
    pub fn ok() -> Self {
        Self::new(200)
    }

    /// The status code.
    pub fn status(&self) -> u16 {
        self.status
    }

    /// Adds a header field. For ordinary responses, the final [`keep_alive`](Self::keep_alive)
    /// decision overrides persistence tokens in `Connection` but preserves other options.
    /// The body determines `Content-Length`.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        let name = name.into();
        let value = value.into();
        if name.eq_ignore_ascii_case("Connection") {
            if is_persistence_token(value.trim()) {
                self.explicit_connection = true;
                return self;
            }

            // Coalesce extension options so the encoder writes one Connection field.
            if let Some((_, options)) = self
                .headers
                .iter_mut()
                .find(|(name, _)| name.eq_ignore_ascii_case("Connection"))
            {
                options.push(',');
                options.push_str(&value);
                return self;
            }
        }

        self.headers.push((name, value));
        self
    }

    /// Sets the `Content-Type` header field.
    pub fn content_type(self, media_type: impl Into<String>) -> Self {
        self.header("Content-Type", media_type)
    }

    /// Sets the body. Set the content type as well, with [`content_type`](Self::content_type).
    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }

    /// Sets a plain text body, `text/plain; charset=utf-8`.
    pub fn text(self, text: impl Into<String>) -> Self {
        self.content_type("text/plain; charset=utf-8")
            .body(Bytes::from(text.into()))
    }

    /// Sets an HTML body, `text/html; charset=utf-8`.
    pub fn html(self, html: impl Into<String>) -> Self {
        self.content_type("text/html; charset=utf-8")
            .body(Bytes::from(html.into()))
    }

    /// Sets a JSON body, `application/json`, from text that is already JSON.
    pub fn json(self, json: impl Into<String>) -> Self {
        self.content_type("application/json")
            .body(Bytes::from(json.into()))
    }

    /// Whether to keep the connection open for another request after this response; otherwise
    /// the response says `Connection: close` and the session closes once it is sent. Default:
    /// `true`, within what the request allows; see
    /// [`HttpSessionExt::respond`](crate::HttpSessionExt::respond). A close-delimited
    /// [`streaming`](Self::streaming) response always closes.
    pub fn keep_alive(mut self, keep_alive: bool) -> Self {
        self.keep_alive = keep_alive && !self.unbounded;
        self
    }

    /// Whether the connection is kept open after this response.
    pub fn is_keep_alive(&self) -> bool {
        self.keep_alive
    }

    /// Makes the body go on until the connection closes, as a stream such as Server-Sent Events
    /// does: no `Content-Length` is sent, and the connection is not kept alive for another
    /// request.
    pub fn streaming(mut self) -> Self {
        self.unbounded = true;
        self.keep_alive = false;
        self
    }

    pub(crate) fn for_request(mut self, request: &HttpRequest) -> Self {
        self.keep_alive &= request.keep_alive();
        self.head_only = request.method() == "HEAD";

        // An HTTP/1.0 client only reuses the connection when told so.
        self.explicit_connection |= request.version() == HttpVersion::Http10;
        self
    }

    /// Writes the response in its wire form. Informational and `204 No Content` responses omit
    /// the body and framing fields. A `304 Not Modified` response may specify the representation
    /// length but carries no body.
    pub fn write_to(&self, buf: &mut BytesMut) {
        let _ = write!(buf, "HTTP/1.1 {} {}\r\n", self.status, reason(self.status));
        let no_framing = matches!(self.status, 100..=199 | 204);
        let mut explicit_length = None;
        let mut transfer_encoded = false;
        let mut connection = None;
        for (name, value) in &self.headers {
            if name.eq_ignore_ascii_case("Content-Length") {
                explicit_length.get_or_insert(value);
                continue;
            }

            if name.eq_ignore_ascii_case("Connection") {
                connection = Some(value);
                continue;
            }

            if name.eq_ignore_ascii_case("Transfer-Encoding") {
                if no_framing {
                    continue;
                }

                transfer_encoded = true;
            }

            buf.extend_from_slice(name.as_bytes());
            buf.extend_from_slice(b": ");
            buf.extend_from_slice(value.as_bytes());
            buf.extend_from_slice(b"\r\n");
        }

        if !no_framing && !self.unbounded && !transfer_encoded {
            if self.status == 304 || (self.head_only && self.body.is_empty()) {
                if let Some(length) = explicit_length {
                    let _ = write!(buf, "Content-Length: {length}\r\n");
                }
            } else {
                let _ = write!(buf, "Content-Length: {}\r\n", self.body.len());
            }
        }

        if let Some(options) = connection {
            self.write_connection(buf, options);
        } else if !self.keep_alive {
            buf.extend_from_slice(b"Connection: close\r\n");
        } else if self.explicit_connection && self.status != 101 {
            buf.extend_from_slice(b"Connection: keep-alive\r\n");
        }

        buf.extend_from_slice(b"\r\n");
        if !no_framing && self.status != 304 && !self.head_only {
            buf.extend_from_slice(&self.body);
        }
    }

    fn write_connection(&self, buf: &mut BytesMut, options: &str) {
        let before = buf.len();
        let mut explicit = self.explicit_connection;
        let mut separator = &b"Connection: "[..];
        for option in options.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            if is_persistence_token(option) {
                explicit = true;
                continue;
            }

            buf.extend_from_slice(separator);
            buf.extend_from_slice(option.as_bytes());
            separator = b", ";
        }

        if !self.keep_alive || (explicit && self.status != 101) {
            buf.extend_from_slice(separator);
            buf.extend_from_slice(if self.keep_alive {
                b"keep-alive"
            } else {
                b"close"
            });
        }

        if buf.len() != before {
            buf.extend_from_slice(b"\r\n");
        }
    }
}

fn is_persistence_token(option: &str) -> bool {
    option.eq_ignore_ascii_case("close") || option.eq_ignore_ascii_case("keep-alive")
}

/// Encodes [`HttpResponse`]s, for [`Session::send_package`](supersocket_server::Session::send_package).
#[derive(Debug, Clone, Copy, Default)]
pub struct HttpEncoder;

impl PackageEncoder<HttpResponse> for HttpEncoder {
    fn encode(&self, response: &HttpResponse, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        response.write_to(buf);
        Ok(())
    }
}

/// The reason phrase of a status code.
fn reason(status: u16) -> &'static str {
    match status {
        100 => "Continue",
        101 => "Switching Protocols",
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        206 => "Partial Content",
        301 => "Moved Permanently",
        302 => "Found",
        303 => "See Other",
        304 => "Not Modified",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        406 => "Not Acceptable",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        411 => "Length Required",
        413 => "Content Too Large",
        414 => "URI Too Long",
        415 => "Unsupported Media Type",
        422 => "Unprocessable Content",
        426 => "Upgrade Required",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_the_wire_form() {
        let mut buf = BytesMut::new();
        HttpResponse::ok()
            .header("X-Trace", "1")
            .text("hi")
            .keep_alive(false)
            .write_to(&mut buf);
        assert_eq!(
            &buf[..],
            &b"HTTP/1.1 200 OK\r\nX-Trace: 1\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 2\r\nConnection: close\r\n\r\nhi"[..]
        );

        let mut buf = BytesMut::new();
        HttpResponse::ok().write_to(&mut buf);
        assert_eq!(&buf[..], b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");

        let mut buf = BytesMut::new();
        HttpResponse::ok()
            .content_type("text/event-stream")
            .streaming()
            .write_to(&mut buf);
        assert_eq!(
            &buf[..],
            &b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"[..]
        );
    }

    #[test]
    fn appends_custom_headers_in_order_before_the_computed_length() {
        let mut buf = BytesMut::from(&b"prior"[..]);
        let response = HttpResponse::ok()
            .header("X-Tag", "café")
            .header("content-LENGTH", "99")
            .header("x-tag", "second")
            .body("ok");

        response.write_to(&mut buf);

        assert_eq!(
            &buf[..],
            "priorHTTP/1.1 200 OK\r\nX-Tag: café\r\nx-tag: second\r\nContent-Length: 2\r\n\r\nok"
                .as_bytes()
        );
    }

    #[test]
    fn no_content_omits_the_automatic_length() {
        let mut buf = BytesMut::new();

        HttpResponse::new(204).write_to(&mut buf);

        assert_eq!(&buf[..], b"HTTP/1.1 204 No Content\r\n\r\n");
    }

    #[test]
    fn no_content_ignores_explicit_framing_and_body() {
        let mut buf = BytesMut::new();
        let response = HttpResponse::new(204)
            .header("Content-Length", "0")
            .header("ETag", "\"v1\"")
            .header("cOnTeNt-LeNgTh", "7")
            .header("TRANSFER-encoding", "chunked")
            .body("ignored")
            .keep_alive(false);

        HttpEncoder.encode(&response, &mut buf).unwrap();

        assert_eq!(
            &buf[..],
            b"HTTP/1.1 204 No Content\r\nETag: \"v1\"\r\nConnection: close\r\n\r\n"
        );
    }

    #[test]
    fn fixed_length_uses_the_final_body_once() {
        for body in ["你好", ""] {
            let mut buf = BytesMut::new();
            let response = HttpResponse::ok()
                .header("Content-Length", "1")
                .body(body)
                .header("content-LENGTH", "12");

            response.write_to(&mut buf);

            let wire = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            assert_eq!(&buf[..], wire.as_bytes());
        }
    }

    #[test]
    fn connection_field_agrees_with_keep_alive() {
        for (keep_alive, field, expected) in [
            (true, "close", "keep-alive"),
            (false, "keep-alive", "close"),
        ] {
            let mut buf = BytesMut::new();
            let response = HttpResponse::ok()
                .header("connection", field)
                .keep_alive(keep_alive);

            response.write_to(&mut buf);

            let wire =
                format!("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: {expected}\r\n\r\n");
            assert_eq!(&buf[..], wire.as_bytes());
        }
    }

    #[test]
    fn connection_preserves_upgrade_and_other_hop_by_hop_options() {
        let mut buf = BytesMut::new();
        HttpResponse::new(426)
            .header("Upgrade", "websocket")
            .header("Connection", "Upgrade")
            .write_to(&mut buf);

        assert_eq!(
            &buf[..],
            b"HTTP/1.1 426 Upgrade Required\r\nUpgrade: websocket\r\nContent-Length: 0\r\nConnection: Upgrade\r\n\r\n"
        );

        for (keep_alive, expected) in [(true, "keep-alive"), (false, "close")] {
            buf.clear();
            HttpResponse::ok()
                .header("Connection", "X-First, CLOSE")
                .header("connection", "keep-alive, X-Second")
                .keep_alive(keep_alive)
                .write_to(&mut buf);

            let wire = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: X-First, X-Second, {expected}\r\n\r\n"
            );
            assert_eq!(&buf[..], wire.as_bytes());
        }
    }

    #[test]
    fn a_close_delimited_stream_cannot_be_made_reusable() {
        let mut buf = BytesMut::new();
        let response = HttpResponse::ok().streaming().keep_alive(true);

        response.write_to(&mut buf);

        assert!(!response.is_keep_alive());
        assert_eq!(&buf[..], b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n");
    }

    #[test]
    fn streaming_and_upgrades_have_no_fixed_length() {
        let mut buf = BytesMut::new();
        HttpResponse::ok()
            .streaming()
            .header("Content-Length", "1")
            .header("Connection", "keep-alive")
            .write_to(&mut buf);
        assert_eq!(&buf[..], b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n");

        buf.clear();
        HttpResponse::new(101)
            .header("Connection", "Upgrade")
            .header("Connection", "close")
            .header("Upgrade", "websocket")
            .write_to(&mut buf);
        assert_eq!(
            &buf[..],
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"
        );
    }

    #[test]
    fn an_explicit_transfer_coding_has_no_content_length() {
        let mut buf = BytesMut::new();
        let response = HttpResponse::ok()
            .header("Content-Length", "99")
            .header("Transfer-Encoding", "chunked")
            .body("2\r\nhi\r\n0\r\n\r\n");

        response.write_to(&mut buf);

        assert_eq!(
            &buf[..],
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\n"
        );
    }

    #[test]
    fn not_modified_can_announce_the_length_of_the_selected_representation() {
        let mut buf = BytesMut::new();

        HttpResponse::new(304)
            .header("Content-Length", "27")
            .body("ignored")
            .write_to(&mut buf);

        assert_eq!(
            &buf[..],
            b"HTTP/1.1 304 Not Modified\r\nContent-Length: 27\r\n\r\n"
        );
    }
}
