use bytes::{Buf, Bytes, BytesMut};
use memchr::memmem::Finder;

use super::Decoder;
use crate::{CommandPackage, PipelineFilter, ProtocolError, TextPackage};

/// Cuts packages at a terminator. The decoder receives a package without the terminator.
pub struct TerminatorFilter<P> {
    /// The search for the terminator, prepared once: it runs for every package.
    terminator: Finder<'static>,
    decoder: Decoder<P>,
    searched: usize,
}

impl<P> TerminatorFilter<P> {
    /// Creates a filter that splits at `terminator` and decodes each package with `decoder`.
    ///
    /// # Panics
    ///
    /// Panics if `terminator` is empty.
    pub fn new(
        terminator: impl Into<Bytes>,
        decoder: impl FnMut(Bytes) -> Result<P, ProtocolError> + Send + 'static,
    ) -> Self {
        let terminator: Bytes = terminator.into();
        assert!(!terminator.is_empty(), "terminator must not be empty");
        Self {
            terminator: Finder::new(&terminator[..]).into_owned(),
            decoder: Box::new(decoder),
            searched: 0,
        }
    }
}

impl<P: Send + 'static> PipelineFilter for TerminatorFilter<P> {
    type Package = P;

    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<P>, ProtocolError> {
        // Skip what earlier calls already searched, minus enough bytes to catch a terminator that
        // was split across two reads.
        let length = self.terminator.needle().len();
        let start = self.searched.saturating_sub(length - 1).min(buf.len());
        let Some(position) = self.terminator.find(&buf[start..]) else {
            self.searched = buf.len();
            return Ok(None);
        };
        let package = buf.split_to(start + position).freeze();
        buf.advance(length);
        self.searched = 0;
        (self.decoder)(package).map(Some)
    }

    fn reset(&mut self) {
        self.searched = 0;
    }
}

/// Text lines ending with `\r\n`, decoded as [`TextPackage`].
#[derive(Default)]
pub struct LineFilter {
    searched: usize,
}

#[inline]
fn find_crlf(haystack: &[u8]) -> Option<usize> {
    let mut pos = 0;
    while let Some(lf) = memchr::memchr(b'\n', &haystack[pos..]) {
        let index = pos + lf;
        if index > 0 && haystack[index - 1] == b'\r' {
            return Some(index - 1);
        }

        pos = index + 1;
    }

    None
}

impl LineFilter {
    // Both line packages own their strings, so decode from the borrowed buffer without
    // splitting out a reference-counted Bytes for every line.
    #[inline]
    fn decode<P>(
        &mut self,
        buf: &mut BytesMut,
        decode: impl FnOnce(&[u8]) -> Result<P, ProtocolError>,
    ) -> Result<Option<P>, ProtocolError> {
        // Include a possible trailing CR from the previous read.
        let start = self.searched.saturating_sub(1).min(buf.len());
        let Some(offset) = find_crlf(&buf[start..]) else {
            self.searched = buf.len();
            return Ok(None);
        };

        let end = start + offset;
        let package = decode(&buf[..end]);
        buf.advance(end + 2);
        self.searched = 0;
        package.map(Some)
    }
}

impl PipelineFilter for LineFilter {
    type Package = TextPackage;

    #[inline]
    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<TextPackage>, ProtocolError> {
        self.decode(buf, |bytes| TextPackage::from_vec(bytes.to_owned()))
    }

    fn reset(&mut self) {
        self.searched = 0;
    }
}

/// Command lines ending with `\r\n`, decoded as [`CommandPackage`].
#[derive(Default)]
pub struct CommandLineFilter(LineFilter);

impl PipelineFilter for CommandLineFilter {
    type Package = CommandPackage;

    #[inline]
    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<CommandPackage>, ProtocolError> {
        self.0.decode(buf, CommandPackage::from_slice)
    }

    fn reset(&mut self) {
        self.0.reset();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filters::test_util::feed;

    fn texts(packages: Vec<TextPackage>) -> Vec<String> {
        packages.into_iter().map(|package| package.text).collect()
    }

    #[test]
    fn decoders_may_hold_state() {
        let mut count = 0;
        let mut filter = TerminatorFilter::new(&b"\n"[..], move |bytes: Bytes| {
            count += 1;
            Ok(format!("{count}:{}", String::from_utf8_lossy(&bytes)))
        });
        let mut buf = BytesMut::from(&b"a\nb\n"[..]);
        assert_eq!(filter.filter(&mut buf).unwrap().unwrap(), "1:a");
        assert_eq!(filter.filter(&mut buf).unwrap().unwrap(), "2:b");
    }

    #[test]
    fn splits_merged_lines() {
        let packages = feed(&mut LineFilter::default(), &[b"a\r\nbb\r\n\r\nccc\r\n"]);
        assert_eq!(texts(packages), ["a", "bb", "", "ccc"]);
    }

    #[test]
    fn handles_terminator_split_across_reads() {
        let packages = feed(
            &mut LineFilter::default(),
            &[b"hel", b"lo\r", b"\nwor", b"ld\r", b"\n"],
        );
        assert_eq!(texts(packages), ["hello", "world"]);
    }

    #[test]
    fn line_filters_only_split_at_crlf_across_all_read_boundaries() {
        let input = "ECHO  你好\n\r!\r\r\n\r\nQUIT\r\n".as_bytes();
        for split in 0..=input.len() {
            let chunks = [&input[..split], &input[split..]];

            let lines = feed(&mut LineFilter::default(), &chunks);
            let commands = feed(&mut CommandLineFilter::default(), &chunks);

            assert_eq!(texts(lines), ["ECHO  你好\n\r!\r", "", "QUIT"]);
            assert_eq!(commands.len(), 3);
            assert_eq!(commands[0].key, "ECHO");
            assert_eq!(commands[0].body, " 你好\n\r!\r");
            assert_eq!(commands[1].key, "");
            assert_eq!(commands[2].key, "QUIT");
        }
    }

    #[test]
    fn invalid_utf8_consumes_only_the_bad_line() {
        let input = &b"ECHO \xff\r\nPING\r\n"[..];
        let mut lines = BytesMut::from(input);
        let mut commands = BytesMut::from(input);

        let line = LineFilter::default().filter(&mut lines).unwrap_err();
        let command = CommandLineFilter::default()
            .filter(&mut commands)
            .unwrap_err();

        assert_eq!(line.message(), "text is not valid UTF-8");
        assert_eq!(command, line);
        assert!(std::error::Error::source(&line).is_none());
        assert!(std::error::Error::source(&command).is_none());
        assert_eq!(&lines[..], b"PING\r\n");
        assert_eq!(commands, lines);
    }

    #[test]
    fn supports_multi_byte_terminators() {
        let mut filter = TerminatorFilter::new(&b"##END##"[..], TextPackage::decode);
        let packages = feed(&mut filter, &[b"one##EN", b"D##two##E", b"ND##"]);
        assert_eq!(texts(packages), ["one", "two"]);
    }

    #[test]
    fn decodes_command_lines() {
        let packages = feed(&mut CommandLineFilter::default(), &[b"ADD 1 2\r\nPING\r\n"]);
        assert_eq!(packages[0].args().collect::<Vec<_>>(), ["1", "2"]);
        assert_eq!(packages[1].key, "PING");
    }
}
