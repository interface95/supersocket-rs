use std::fmt;

use bytes::Bytes;

/// The HTTP version of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HttpVersion {
    /// HTTP/1.0: the connection closes after the response unless the client asked to keep it.
    Http10,
    /// HTTP/1.1: the connection is kept alive unless either side asks to close it.
    Http11,
}

impl fmt::Display for HttpVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Http10 => "HTTP/1.0",
            Self::Http11 => "HTTP/1.1",
        })
    }
}

/// An HTTP request, as [`HttpFilter`](crate::HttpFilter) produces it: the request line, the
/// header fields and the whole body.
#[derive(Clone, PartialEq, Eq)]
pub struct HttpRequest {
    // Store the parsed text together so short header names and values need no allocations
    // of their own. Only normalized fields go here, keeping equality independent of padding.
    text: String,
    method_end: usize,
    target_end: usize,
    version: HttpVersion,
    headers: Vec<Header>,
    pub(crate) body: Bytes,
}

#[derive(Clone, PartialEq, Eq)]
struct Header {
    start: usize,
    name_len: usize,
    end: usize,
}

impl fmt::Debug for HttpRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpRequest")
            .field("method", &self.method())
            .field("target", &self.target())
            .field("version", &self.version)
            .field("headers", &self.headers().collect::<Vec<_>>())
            .field("body", &self.body)
            .finish()
    }
}

impl HttpRequest {
    pub(crate) fn new(method: &str, target: &str, version: HttpVersion, head_len: usize) -> Self {
        let mut text = String::with_capacity(head_len);
        text.push_str(method);
        text.push_str(target);
        Self {
            method_end: method.len(),
            target_end: text.len(),
            text,
            version,
            headers: Vec::new(),
            body: Bytes::new(),
        }
    }

    pub(crate) fn push_header(&mut self, name: &str, value: &str) {
        let start = self.text.len();
        self.text.push_str(name);
        self.text.push_str(value);
        self.headers.push(Header {
            start,
            name_len: name.len(),
            end: self.text.len(),
        });
    }

    pub(crate) fn release_padding(&mut self) {
        // A head padded with optional whitespace can be much larger than the parsed fields.
        if !self.headers.is_empty() && self.text.capacity() / 2 > self.text.len() {
            self.text.shrink_to_fit();
        }
    }

    /// The method, such as `GET` or `POST`, as the client wrote it.
    pub fn method(&self) -> &str {
        &self.text[..self.method_end]
    }

    /// The request target as the client wrote it, such as `/items?page=2`.
    pub fn target(&self) -> &str {
        &self.text[self.method_end..self.target_end]
    }

    /// The path of the target: what comes before the query, such as `/items`.
    pub fn path(&self) -> &str {
        let target = self.target();
        target.split_once('?').map_or(target, |(path, _)| path)
    }

    /// The query of the target, without the `?`, such as `page=2`.
    pub fn query(&self) -> Option<&str> {
        self.target().split_once('?').map(|(_, query)| query)
    }

    /// The HTTP version.
    pub fn version(&self) -> HttpVersion {
        self.version
    }

    /// The value of the first header field called `name`, compared ignoring case.
    #[inline]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.values(name).next()
    }

    pub(crate) fn values<'a>(&'a self, name: &str) -> impl Iterator<Item = &'a str> {
        self.headers
            .iter()
            .filter(move |header| {
                header.name_len == name.len()
                    && self.text[header.start..header.start + name.len()].eq_ignore_ascii_case(name)
            })
            .map(|header| &self.text[header.start + header.name_len..header.end])
    }

    /// Every header field, in the order received.
    pub fn headers(&self) -> impl Iterator<Item = (&str, &str)> {
        self.headers
            .iter()
            .map(|header| self.text[header.start..header.end].split_at(header.name_len))
    }

    /// Whether the comma-separated values of the header fields called `name` include `token`,
    /// ignoring case.
    pub fn has_token(&self, name: &str, token: &str) -> bool {
        self.values(name)
            .flat_map(|value| value.split(','))
            .any(|value| value.trim().eq_ignore_ascii_case(token))
    }

    /// The body; empty when there is none.
    pub fn body(&self) -> &Bytes {
        &self.body
    }

    /// The body as text, when it is UTF-8.
    pub fn body_text(&self) -> Option<&str> {
        std::str::from_utf8(&self.body).ok()
    }

    /// The `Content-Type` header field.
    pub fn content_type(&self) -> Option<&str> {
        self.header("Content-Type")
    }

    /// Whether the client wants the connection kept open for another request: on HTTP/1.1
    /// unless it says `Connection: close`, on HTTP/1.0 only if it says `Connection: keep-alive`.
    pub fn keep_alive(&self) -> bool {
        match self.version {
            HttpVersion::Http11 => !self.has_token("Connection", "close"),
            HttpVersion::Http10 => self.has_token("Connection", "keep-alive"),
        }
    }

    /// Whether the client accepts a Server-Sent Events stream, `text/event-stream`.
    pub fn accepts_event_stream(&self) -> bool {
        self.header("Accept").is_some_and(|accept| {
            accept.split(',').any(|media| {
                let media = media.split(';').next().unwrap_or("").trim();
                media.eq_ignore_ascii_case("text/event-stream") || media == "*/*"
            })
        })
    }

    /// The `Last-Event-ID` header field, with which a client resumes a Server-Sent Events
    /// stream.
    pub fn last_event_id(&self) -> Option<&str> {
        self.header("Last-Event-ID")
    }
}
