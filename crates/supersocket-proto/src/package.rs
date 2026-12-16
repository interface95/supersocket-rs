use bytes::Bytes;

use crate::ProtocolError;

/// A package of UTF-8 text, produced by [`LineFilter`](crate::LineFilter).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextPackage {
    /// The text, without the terminator.
    pub text: String,
}

impl TextPackage {
    /// Decodes UTF-8 text.
    #[inline]
    pub fn decode(buf: Bytes) -> Result<Self, ProtocolError> {
        Self::from_vec(buf.into())
    }

    #[inline]
    pub(crate) fn from_vec(buf: Vec<u8>) -> Result<Self, ProtocolError> {
        String::from_utf8(buf)
            .map(|text| Self { text })
            .map_err(|_| ProtocolError::new("text is not valid UTF-8"))
    }
}

/// A command line such as `ADD 1 2`, produced by [`CommandLineFilter`](crate::CommandLineFilter).
///
/// The first word is the key that selects a command. The rest of the line is the body, and the
/// body split by whitespace gives the arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandPackage {
    /// The first word of the line.
    pub key: String,
    /// Everything after the key and the space that follows it.
    pub body: String,
}

impl CommandPackage {
    /// Decodes a UTF-8 command line.
    #[inline]
    pub fn decode(buf: Bytes) -> Result<Self, ProtocolError> {
        Self::from_slice(&buf)
    }

    #[inline]
    pub(crate) fn from_slice(buf: &[u8]) -> Result<Self, ProtocolError> {
        let text =
            std::str::from_utf8(buf).map_err(|_| ProtocolError::new("text is not valid UTF-8"))?;
        Ok(Self::from_line(text))
    }

    /// Parses a command line that is already valid UTF-8, without a line terminator.
    /// Only the first ASCII space separates the key and body. All other whitespace is kept.
    ///
    /// ```
    /// use supersocket_proto::CommandPackage;
    ///
    /// let command = CommandPackage::from_line("ECHO  你好");
    /// assert_eq!(command.key, "ECHO");
    /// assert_eq!(command.body, " 你好");
    /// ```
    #[inline]
    pub fn from_line(text: &str) -> Self {
        let (key, body) = match memchr::memchr(b' ', text.as_bytes()) {
            Some(at) => (&text[..at], &text[at + 1..]),
            None => (text, ""),
        };
        Self {
            key: key.to_owned(),
            body: body.to_owned(),
        }
    }

    /// The arguments: the body split at whitespace.
    #[inline]
    pub fn args(&self) -> impl Iterator<Item = &str> {
        self.body.split_whitespace()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_package_splits_key_body_and_args() {
        let package = CommandPackage::decode(Bytes::from_static(b"ADD 1  2")).unwrap();
        assert_eq!(package.key, "ADD");
        assert_eq!(package.body, "1  2");
        assert_eq!(package.args().collect::<Vec<_>>(), ["1", "2"]);

        let package = CommandPackage::decode(Bytes::from_static(b"PING")).unwrap();
        assert_eq!((package.key.as_str(), package.body.as_str()), ("PING", ""));
        assert_eq!(package.args().count(), 0);
    }

    #[test]
    fn command_package_preserves_text_boundaries() {
        for (input, key, body) in [
            ("", "", ""),
            ("PING", "PING", ""),
            ("PING ", "PING", ""),
            (" ", "", ""),
            ("  ", "", " "),
            (" NAME alice", "", "NAME alice"),
            ("ECHO  你好\t世界 🚀", "ECHO", " 你好\t世界 🚀"),
            ("ECHO\u{00a0}hello", "ECHO\u{00a0}hello", ""),
            ("\tPING", "\tPING", ""),
        ] {
            let package = CommandPackage::decode(Bytes::copy_from_slice(input.as_bytes())).unwrap();
            assert_eq!((package.key.as_str(), package.body.as_str()), (key, body));
        }

        let package =
            CommandPackage::decode(Bytes::from_static("ECHO a\tb\u{2003}c".as_bytes())).unwrap();
        assert_eq!(package.args().collect::<Vec<_>>(), ["a", "b", "c"]);
    }

    #[test]
    fn command_package_preserves_invalid_utf8_errors() {
        for input in [&b"\xff"[..], &b"ECHO \xff"[..], &b"ECHO \xe4\xb8"[..]] {
            let error = CommandPackage::decode(Bytes::copy_from_slice(input)).unwrap_err();
            assert_eq!(error.to_string(), "protocol error: text is not valid UTF-8");
            assert!(std::error::Error::source(&error).is_none());
        }
    }

    #[test]
    fn invalid_utf8_is_a_protocol_error() {
        assert!(TextPackage::decode(Bytes::from_static(&[0xff, 0xfe])).is_err());
    }
}
