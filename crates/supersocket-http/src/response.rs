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
    /// The body determines `Content-Length`. A new `Content-Type` replaces the previous one.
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

        if name.eq_ignore_ascii_case("Content-Type") {
            if let Some(field) = self
                .headers
                .iter_mut()
                .find(|(key, _)| key.eq_ignore_ascii_case("Content-Type"))
            {
                *field = (name, value);
                return self;
            }
        }

        self.headers.push((name, value));
        self
    }

    /// Sets `Content-Type`, replacing any earlier values regardless of field name case.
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
    /// does: no `Content-Length` or `Transfer-Encoding` is sent, and the connection is not kept
    /// alive for another request.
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

    pub(crate) fn is_head_only(&self) -> bool {
        self.head_only
    }

    pub(crate) fn has_body(&self) -> bool {
        !self.body.is_empty()
    }

    pub(crate) fn has_event_stream_content_type(&self) -> bool {
        self.headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("Content-Type")
                && value
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .eq_ignore_ascii_case("text/event-stream")
        })
    }

    /// Writes the response in its wire form. Informational and `204 No Content` responses omit
    /// the body and framing fields. A `304 Not Modified` response may specify the representation
    /// length but carries no body.
    pub fn write_to(&self, buf: &mut BytesMut) {
        write_status_line(buf, self.status);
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
                if no_framing || self.unbounded {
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

// All standard status lines are constant, including the decimal status code.
fn write_status_line(buf: &mut BytesMut, status: u16) {
    let line: &[u8] = match status {
        100 => b"HTTP/1.1 100 Continue\r\n",
        101 => b"HTTP/1.1 101 Switching Protocols\r\n",
        200 => b"HTTP/1.1 200 OK\r\n",
        201 => b"HTTP/1.1 201 Created\r\n",
        202 => b"HTTP/1.1 202 Accepted\r\n",
        204 => b"HTTP/1.1 204 No Content\r\n",
        206 => b"HTTP/1.1 206 Partial Content\r\n",
        301 => b"HTTP/1.1 301 Moved Permanently\r\n",
        302 => b"HTTP/1.1 302 Found\r\n",
        303 => b"HTTP/1.1 303 See Other\r\n",
        304 => b"HTTP/1.1 304 Not Modified\r\n",
        307 => b"HTTP/1.1 307 Temporary Redirect\r\n",
        308 => b"HTTP/1.1 308 Permanent Redirect\r\n",
        400 => b"HTTP/1.1 400 Bad Request\r\n",
        401 => b"HTTP/1.1 401 Unauthorized\r\n",
        403 => b"HTTP/1.1 403 Forbidden\r\n",
        404 => b"HTTP/1.1 404 Not Found\r\n",
        405 => b"HTTP/1.1 405 Method Not Allowed\r\n",
        406 => b"HTTP/1.1 406 Not Acceptable\r\n",
        408 => b"HTTP/1.1 408 Request Timeout\r\n",
        409 => b"HTTP/1.1 409 Conflict\r\n",
        410 => b"HTTP/1.1 410 Gone\r\n",
        411 => b"HTTP/1.1 411 Length Required\r\n",
        413 => b"HTTP/1.1 413 Content Too Large\r\n",
        414 => b"HTTP/1.1 414 URI Too Long\r\n",
        415 => b"HTTP/1.1 415 Unsupported Media Type\r\n",
        422 => b"HTTP/1.1 422 Unprocessable Content\r\n",
        426 => b"HTTP/1.1 426 Upgrade Required\r\n",
        429 => b"HTTP/1.1 429 Too Many Requests\r\n",
        431 => b"HTTP/1.1 431 Request Header Fields Too Large\r\n",
        500 => b"HTTP/1.1 500 Internal Server Error\r\n",
        501 => b"HTTP/1.1 501 Not Implemented\r\n",
        502 => b"HTTP/1.1 502 Bad Gateway\r\n",
        503 => b"HTTP/1.1 503 Service Unavailable\r\n",
        504 => b"HTTP/1.1 504 Gateway Timeout\r\n",
        _ => {
            let _ = write!(buf, "HTTP/1.1 {status} \r\n");
            return;
        }
    };
    buf.extend_from_slice(line);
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
    fn status_lines_preserve_standard_phrases_and_unknown_codes() {
        for (code, expected) in [
            (200, "HTTP/1.1 200 OK"),
            (404, "HTTP/1.1 404 Not Found"),
            (503, "HTTP/1.1 503 Service Unavailable"),
            (599, "HTTP/1.1 599 "),
        ] {
            let mut buf = BytesMut::new();
            HttpResponse::new(code).write_to(&mut buf);
            assert_eq!(
                std::str::from_utf8(&buf).unwrap().lines().next(),
                Some(expected)
            );
        }
    }

    #[test]
    fn setting_content_type_replaces_all_previous_values_only() {
        for response in [
            HttpResponse::ok()
                .text("{}")
                .header("Content-Type", "application/json"),
            HttpResponse::ok()
                .text("{}")
                .content_type("application/json"),
            HttpResponse::ok()
                .header("content-TYPE", "text/csv")
                .header("Content-Type", "text/plain")
                .json("{}"),
        ] {
            let mut buf = BytesMut::new();
            response
                .header("Set-Cookie", "a=1")
                .header("Set-Cookie", "b=2")
                .write_to(&mut buf);
            let wire = std::str::from_utf8(&buf).unwrap();
            assert_eq!(
                wire.to_ascii_lowercase().matches("content-type:").count(),
                1
            );
            assert!(wire.contains("Content-Type: application/json\r\n"));
            assert_eq!(wire.matches("Set-Cookie:").count(), 2);
        }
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

    #[test]
    fn close_delimited_streams_strip_conflicting_transfer_encoding_and_content_length() {
        use supersocket_proto::PipelineFilter as _;

        let head = crate::HttpFilter::default()
            .filter(&mut BytesMut::from("HEAD / HTTP/1.1\r\n\r\n"))
            .unwrap()
            .unwrap();

        for response in [
            HttpResponse::ok()
                .header("Transfer-Encoding", "chunked")
                .header("transfer-encoding", "gzip")
                .header("Content-Length", "99")
                .streaming(),
            HttpResponse::ok()
                .streaming()
                .header("TRANSFER-ENCODING", "chunked")
                .header("content-length", "0")
                .keep_alive(true),
            HttpResponse::ok()
                .header("Transfer-Encoding", "chunked")
                .header("Content-Length", "42")
                .body("ignored")
                .for_request(&head)
                .streaming(),
        ] {
            let mut buf = BytesMut::new();
            response.write_to(&mut buf);
            assert_eq!(&buf[..], b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n");
        }
    }
}
