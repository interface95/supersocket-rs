use std::{any::Any, fmt, future::poll_fn, io, mem::MaybeUninit, pin::Pin, task::Poll};

use bytes::{BufMut, BytesMut};
use supersocket_proto::{BoxFilter, ProtocolError};
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

use crate::catch_panic_sync;

/// Bytes read per poll while nothing is buffered. They are read into the stack and only what
/// arrived is copied to the heap, so a connection waiting for data holds no buffer.
const STACK_READ_SIZE: usize = 8 * 1024;

/// Limits of a [`PackageReader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadOptions {
    /// Largest package, framing included. Bytes already consumed while the package is incomplete
    /// count towards this limit too. A longer package is an error once this much arrives without
    /// completing it. Default: 1 MiB.
    pub max_package_length: usize,
    /// How much to read at a time while a package is incomplete. Zero selects the default of 4 KiB.
    pub receive_buffer_size: usize,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            max_package_length: 1024 * 1024,
            receive_buffer_size: 4 * 1024,
        }
    }
}

impl ReadOptions {
    fn normalized(mut self) -> Self {
        // A zero-length read of a partial package would look like EOF.
        if self.receive_buffer_size == 0 {
            self.receive_buffer_size = Self::default().receive_buffer_size;
        }

        self
    }
}

/// Why a [`PackageReader`] could not return the next package.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReadError {
    /// Reading from the connection failed.
    #[error("read failed: {0}")]
    Io(#[from] io::Error),
    /// The pipeline filter rejected the data.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    /// The maximum package length was buffered without completing a package.
    #[error("package exceeds the maximum length of {limit} bytes")]
    TooLarge {
        /// The maximum package length.
        limit: usize,
    },
    /// The pipeline filter panicked; the value is the panic message.
    #[error("the pipeline filter panicked: {0}")]
    FilterPanicked(String),
}

impl From<ReadError> for io::Error {
    /// I/O errors as they were; any other error as [`ErrorKind::InvalidData`](io::ErrorKind).
    fn from(error: ReadError) -> Self {
        match error {
            ReadError::Io(error) => error,
            other => io::Error::new(io::ErrorKind::InvalidData, other),
        }
    }
}

/// Reads packages from `R`, cutting the byte stream with a pipeline filter.
///
/// ```
/// use supersocket_connection::{PackageReader, ReadOptions};
/// use supersocket_proto::LineFilter;
///
/// # async fn run() -> Result<(), supersocket_connection::ReadError> {
/// let data: &[u8] = b"hello\r\nworld\r\n";
/// let mut reader = PackageReader::new(data, Box::new(LineFilter::default()), ReadOptions::default());
/// assert_eq!(reader.next().await?.unwrap().text, "hello");
/// assert_eq!(reader.next().await?.unwrap().text, "world");
/// assert!(reader.next().await?.is_none());
/// # Ok(())
/// # }
/// ```
pub struct PackageReader<R, P> {
    reader: R,
    filter: BoxFilter<P>,
    buf: BytesMut,
    options: ReadOptions,
    /// Bytes consumed by the filter while the current package is still incomplete.
    consumed: usize,
    /// Do not retroactively shrink a package's budget once decoding has begun.
    partial_limit: usize,
    end: End,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    Reading,
    /// A filter installed at EOF must see any leftover frames before its EOF hook.
    Buffered,
    Draining,
    Finished,
}

impl<R, P> PackageReader<R, P>
where
    R: AsyncRead + Unpin,
    P: Send + 'static,
{
    /// Creates a reader that cuts what `reader` delivers into packages with `filter`.
    pub fn new(reader: R, filter: BoxFilter<P>, options: ReadOptions) -> Self {
        Self::with_buffered(reader, filter, options, BytesMut::new())
    }

    /// Like [`new`](Self::new), for a reader whose first bytes were already read, such as data
    /// that arrived together with a PROXY protocol header. They are cut into packages first.
    pub fn with_buffered(
        reader: R,
        filter: BoxFilter<P>,
        options: ReadOptions,
        buffered: BytesMut,
    ) -> Self {
        Self {
            reader,
            filter,
            buf: buffered,
            options: options.normalized(),
            consumed: 0,
            partial_limit: 0,
            end: End::Reading,
        }
    }

    /// Updates read limits without replacing the filter or dropping buffered bytes. A smaller
    /// package limit applies from the next package if decoding is already underway. A larger
    /// limit and the new read size apply immediately, including to an incomplete package.
    pub fn set_options(&mut self, options: ReadOptions) {
        self.options = options.normalized();
    }

    /// Returns the next package, or `Ok(None)` once the connection has ended. An incomplete
    /// package at the end is discarded unless the filter has an explicit EOF rule.
    ///
    /// This is cancel safe: if the future is dropped before it completes, no data is lost.
    pub async fn next(&mut self) -> Result<Option<P>, ReadError> {
        loop {
            if !self.buf.is_empty() || self.is_eof() {
                if let Some(package) = self.try_next()? {
                    return Ok(Some(package));
                }
                if self.is_eof() {
                    return Ok(None);
                }
            }
            self.fill().await?;
        }
    }

    /// Reads more data without decoding it, returning how many bytes arrived; `0` means the
    /// connection has ended. Use it after [`try_next`](Self::try_next) returned `Ok(None)`.
    ///
    /// On EOF, keep calling [`try_next`](Self::try_next) until it returns `Ok(None)` to drain
    /// any final packages. While nothing is buffered, nothing is allocated until data arrives.
    /// This is cancel safe.
    #[inline]
    pub async fn fill(&mut self) -> Result<usize, ReadError> {
        if self.is_eof() {
            return Ok(0);
        }
        let limit = self.options.max_package_length.max(self.partial_limit);
        let available = limit.saturating_sub(self.consumed);
        if self.buf.len() >= available {
            return Err(ReadError::TooLarge { limit });
        }

        // Never buffer more than the limit, so that no package can exceed it.
        let room = available - self.buf.len();
        let read = read_some(
            &mut self.reader,
            &mut self.buf,
            self.options.receive_buffer_size,
            room,
        )
        .await?;
        if read == 0 {
            self.end = End::Draining;
        }
        Ok(read)
    }

    /// Whether the stream has ended. The filter may still yield final packages.
    pub fn is_eof(&self) -> bool {
        self.end != End::Reading
    }

    /// Discards buffered and subsequent input until the peer disconnects. Used by one-way
    /// streams that have stopped dispatching packages but must still observe EOF.
    pub async fn discard_until_eof(&mut self) -> io::Result<()> {
        self.buf = BytesMut::new();
        if !self.is_eof() {
            poll_fn(|cx| {
                // Keep scratch space off the suspended session. Yield after a full poll
                // even when a custom reader always has more bytes immediately ready.
                let mut stack = [MaybeUninit::uninit(); STACK_READ_SIZE];
                let mut buf = ReadBuf::uninit(&mut stack);
                std::task::ready!(Pin::new(&mut self.reader).poll_read(cx, &mut buf))?;
                if buf.filled().is_empty() {
                    return Poll::Ready(Ok::<_, io::Error>(()));
                }

                cx.waker().wake_by_ref();
                Poll::Pending
            })
            .await?;
        }
        self.end = End::Finished;
        Ok(())
    }

    /// Returns the next package if it has already been received, without reading. `Ok(None)`
    /// means more data is needed or all packages have been drained at EOF.
    pub fn try_next(&mut self) -> Result<Option<P>, ReadError> {
        self.try_next_with_context(None)
    }

    /// Like [`try_next`](Self::try_next), passing the state already installed on the
    /// initial filter to any new filters selected during this call.
    pub fn try_next_with_context(
        &mut self,
        state: Option<&dyn Any>,
    ) -> Result<Option<P>, ReadError> {
        if self.end == End::Finished {
            return Ok(None);
        }
        while !self.buf.is_empty() || self.is_eof() {
            if self.buf.is_empty() {
                self.end = End::Draining;
            }
            let limit = self.options.max_package_length.max(self.partial_limit);
            let available = limit.saturating_sub(self.consumed);
            if available == 0 {
                return Err(ReadError::TooLarge { limit });
            }
            // Pre-read data may contain many packages. Give the filter the same bounded view
            // as fill(), keeping the rest out of reach until earlier bytes are consumed.
            let tail = (self.buf.len() > available).then(|| self.buf.split_off(available));
            let before = self.buf.len();
            let step = catch_panic_sync(|| {
                decode_step(&mut self.filter, &mut self.buf, state, &mut self.end)
            });
            let remaining = self.buf.len();
            let more_buffered = tail.is_some();
            if let Some(tail) = tail {
                // Restore unread bytes even if the filter failed or panicked.
                self.buf.unsplit(tail);
            }
            let step = step.map_err(ReadError::FilterPanicked)??;
            match step {
                Step::Package(package) => {
                    self.consumed = 0;
                    self.partial_limit = 0;
                    return Ok(Some(package));
                }
                Step::Switched => {
                    self.consumed = 0;
                    self.partial_limit = 0;
                }
                Step::NeedMore if self.end == End::Buffered => self.end = End::Draining,
                Step::NeedMore if self.end == End::Draining => {
                    self.end = End::Finished;
                    break;
                }
                Step::NeedMore => {
                    self.partial_limit = limit;
                    self.consumed += before.saturating_sub(remaining);
                    if remaining >= limit.saturating_sub(self.consumed) {
                        return Err(ReadError::TooLarge { limit });
                    }
                    if !more_buffered {
                        break;
                    }
                }
            }
        }
        Ok(None)
    }

    /// The underlying reader, for writing to a stream between packages, as a handshake does.
    /// Reading from it directly skips the bytes buffered here.
    pub fn get_mut(&mut self) -> &mut R {
        &mut self.reader
    }

    /// The bytes received but not consumed yet. Empty right after a package means the peer
    /// sent nothing past it, which a handshake may require.
    pub fn buffered(&self) -> &[u8] {
        &self.buf
    }

    /// Returns the underlying reader and the bytes received but not consumed yet.
    pub fn into_parts(self) -> (R, BytesMut) {
        (self.reader, self.buf)
    }
}

impl<R, P> fmt::Debug for PackageReader<R, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PackageReader")
            .field("buffered", &self.buf.len())
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

enum Step<P> {
    Package(P),
    Switched,
    NeedMore,
}

/// Runs the filter once: decodes a package if one is complete and applies a filter switch.
fn decode_step<P: Send + 'static>(
    filter: &mut BoxFilter<P>,
    buf: &mut BytesMut,
    state: Option<&dyn Any>,
    end: &mut End,
) -> Result<Step<P>, ProtocolError> {
    let package = if *end == End::Draining {
        filter.filter_eof(buf)?
    } else {
        filter.filter(buf)?
    };
    let switched = match filter.next_filter() {
        Some(mut next) => {
            filter.reset();
            if let Some(state) = state {
                next.set_context(state);
            }

            *filter = next;
            if *end == End::Draining {
                *end = End::Buffered;
            }
            true
        }
        None => false,
    };
    Ok(match package {
        Some(package) => {
            if !switched {
                filter.reset();
            }
            Step::Package(package)
        }
        None if switched => Step::Switched,
        None => Step::NeedMore,
    })
}

/// Reads up to `room` more bytes into `buf`. While `buf` is empty, nothing is allocated until data
/// arrives.
async fn read_some<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
    chunk_size: usize,
    room: usize,
) -> io::Result<usize> {
    if !buf.is_empty() {
        let chunk = chunk_size.min(room);
        buf.reserve(chunk);
        return reader.read_buf(&mut (&mut *buf).limit(chunk)).await;
    }
    let size = STACK_READ_SIZE.min(room);
    poll_fn(|cx| {
        let mut stack = [MaybeUninit::<u8>::uninit(); STACK_READ_SIZE];
        let mut read_buf = ReadBuf::uninit(&mut stack[..size]);
        let data = match Pin::new(&mut *reader).poll_read(cx, &mut read_buf) {
            Poll::Ready(Ok(())) if !read_buf.filled().is_empty() => read_buf.filled(),
            idle => {
                // Release the previous allocation before yielding, including on cancellation.
                *buf = BytesMut::new();
                return idle.map_ok(|()| 0);
            }
        };

        // After advance/split_to, capacity describes only the tail. Request one byte past it
        // so a small read cannot pin a large allocation just because it fits in the tail.
        let tail = buf.capacity();
        if tail <= STACK_READ_SIZE
            && buf.try_reclaim(data.len().max(tail + 1))
            && buf.capacity() <= STACK_READ_SIZE
        {
            buf.extend_from_slice(data);
        } else {
            *buf = BytesMut::from(data);
        }

        Poll::Ready(Ok(data.len()))
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use supersocket_proto::{
        FixedSizeFilter, LineFilter, PipelineFilter, PipelineFilterExt, TerminatorFilter,
        TextPackage,
    };
    use tokio::io::AsyncWriteExt;

    use super::*;

    fn lines<R: AsyncRead + Unpin>(
        reader: R,
        options: ReadOptions,
    ) -> PackageReader<R, TextPackage> {
        PackageReader::new(reader, Box::new(LineFilter::default()), options)
    }

    #[tokio::test]
    async fn reads_packages_delivered_in_pieces() {
        let (client, server) = tokio::io::duplex(64);
        let mut reader = lines(server, ReadOptions::default());
        let writer = tokio::spawn(async move {
            let mut client = client;
            for piece in [&b"hel"[..], b"lo\r", b"\nwor", b"ld\r\n"] {
                client.write_all(piece).await.unwrap();
                tokio::task::yield_now().await;
            }
        });
        assert_eq!(reader.next().await.unwrap().unwrap().text, "hello");
        assert_eq!(reader.next().await.unwrap().unwrap().text, "world");
        writer.await.unwrap();
        assert!(reader.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn zero_receive_buffer_size_uses_the_default_for_partial_packages() {
        let options = ReadOptions {
            receive_buffer_size: 0,
            ..ReadOptions::default()
        };
        let mut reader = PackageReader::with_buffered(
            &b"lo\r\n"[..],
            Box::new(LineFilter::default()),
            options,
            BytesMut::from(&b"hel"[..]),
        );

        let package = reader.next().await.unwrap();

        assert_eq!(package.unwrap().text, "hello");
        assert!(reader.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn fill_reads_without_decoding() {
        let data: &[u8] = b"partial";
        let mut reader = lines(data, ReadOptions::default());
        assert!(reader.try_next().unwrap().is_none());
        assert_eq!(reader.fill().await.unwrap(), 7);
        assert!(reader.try_next().unwrap().is_none());
        assert_eq!(reader.fill().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn ready_reads_reuse_small_buffers_but_idle_readers_release_them() {
        let (mut peer, stream) = tokio::io::duplex(64);
        let mut reader = lines(stream, ReadOptions::default());
        reader.buf = BytesMut::with_capacity(1024);
        reader.buf.extend_from_slice(b"one\r\n");
        assert_eq!(reader.try_next().unwrap().unwrap().text, "one");

        peer.write_all(b"two\r\n").await.unwrap();
        assert_eq!(reader.fill().await.unwrap(), 5);
        assert!(reader.buf.capacity() >= 1019);
        assert_eq!(reader.try_next().unwrap().unwrap().text, "two");

        tokio::select! {
            biased;
            result = reader.fill() => panic!("expected pending, got {result:?}"),
            () = std::future::ready(()) => {}
        }

        assert_eq!(reader.buf.capacity(), 0);
        peer.write_all(b"three\r\n").await.unwrap();
        assert_eq!(reader.next().await.unwrap().unwrap().text, "three");
        drop(peer);
        assert!(reader.next().await.unwrap().is_none());
        assert_eq!(reader.buf.capacity(), 0);
    }

    #[tokio::test]
    async fn a_small_ready_read_does_not_pin_an_oversized_buffer() {
        for consumed in [5, STACK_READ_SIZE * 2 - 5] {
            let mut reader = lines(&b"two\r\n"[..], ReadOptions::default());
            reader.buf = BytesMut::with_capacity(STACK_READ_SIZE * 2);
            reader.buf.resize(consumed - 2, b'x');
            reader.buf.extend_from_slice(b"\r\n");
            assert_eq!(reader.try_next().unwrap().unwrap().text.len(), consumed - 2);

            assert_eq!(reader.fill().await.unwrap(), 5);

            let allocation = Vec::from(reader.into_parts().1);
            assert_eq!(allocation, b"two\r\n");
            assert!(allocation.capacity() <= STACK_READ_SIZE);
        }
    }

    #[tokio::test]
    async fn packages_may_not_exceed_the_maximum_length() {
        let options = ReadOptions {
            max_package_length: 16,
            ..ReadOptions::default()
        };
        // Exactly the limit, terminator included.
        let data: &[u8] = b"xxxxxxxxxxxxxx\r\n";
        let package = lines(data, options).next().await.unwrap().unwrap();
        assert_eq!(package.text, "xxxxxxxxxxxxxx");
        // One byte more, although it would arrive in one read.
        let data: &[u8] = b"xxxxxxxxxxxxxxx\r\n";
        assert!(matches!(
            lines(data, options).next().await,
            Err(ReadError::TooLarge { limit: 16 })
        ));
    }

    #[tokio::test]
    async fn enforces_the_maximum_package_length() {
        let data: &[u8] = &[b'x'; 64];
        let options = ReadOptions {
            max_package_length: 16,
            ..ReadOptions::default()
        };
        assert!(matches!(
            lines(data, options).next().await,
            Err(ReadError::TooLarge { limit: 16 })
        ));
    }

    struct Panicky;

    impl PipelineFilter for Panicky {
        type Package = ();

        fn filter(&mut self, _buf: &mut BytesMut) -> Result<Option<()>, ProtocolError> {
            panic!("filter exploded")
        }
    }

    #[tokio::test]
    async fn turns_filter_panics_into_errors() {
        let data: &[u8] = b"anything";
        let mut reader = PackageReader::new(data, Box::new(Panicky), ReadOptions::default());
        assert!(matches!(
            reader.next().await,
            Err(ReadError::FilterPanicked(message)) if message == "filter exploded"
        ));
    }

    #[tokio::test]
    async fn bytes_read_earlier_come_first() {
        let data: &[u8] = b"lo\r\n";
        let mut reader = PackageReader::with_buffered(
            data,
            Box::new(LineFilter::default()),
            ReadOptions::default(),
            BytesMut::from(&b"hel"[..]),
        );
        assert_eq!(reader.next().await.unwrap().unwrap().text, "hello");
    }

    #[test]
    fn buffered_packages_respect_the_limit_before_decoding() {
        let decoded = Arc::new(AtomicUsize::new(0));
        let filter = TerminatorFilter::new(&b"\r\n"[..], {
            let decoded = decoded.clone();
            move |bytes| {
                decoded.fetch_add(1, Ordering::SeqCst);
                TextPackage::decode(bytes)
            }
        });
        let mut reader = PackageReader::with_buffered(
            &b""[..],
            Box::new(filter),
            ReadOptions {
                max_package_length: 8,
                ..ReadOptions::default()
            },
            BytesMut::from(&b"a\r\n0123456789ABCDEF\r\n"[..]),
        );
        assert_eq!(reader.try_next().unwrap().unwrap().text, "a");
        assert!(matches!(
            reader.try_next(),
            Err(ReadError::TooLarge { limit: 8 })
        ));
        assert_eq!(decoded.load(Ordering::SeqCst), 1);
        let (_, rest) = reader.into_parts();
        assert_eq!(&rest[..], b"0123456789ABCDEF\r\n");
    }

    #[tokio::test]
    async fn updating_a_partial_package_preserves_its_budget_but_limits_the_buffered_tail() {
        let mut reader = PackageReader::with_buffered(
            &b"def\r\nnext\r\n"[..],
            Box::new(LineFilter::default()),
            ReadOptions::default(),
            BytesMut::from(&b"abc"[..]),
        );
        assert!(reader.try_next().unwrap().is_none());

        reader.set_options(ReadOptions {
            max_package_length: 4,
            receive_buffer_size: 1,
        });
        assert_eq!(reader.fill().await.unwrap(), 1);
        reader.set_options(ReadOptions {
            max_package_length: 4,
            receive_buffer_size: 0,
        });

        assert_eq!(reader.next().await.unwrap().unwrap().text, "abcdef");
        assert_eq!(reader.buffered(), b"next\r\n");
        assert!(matches!(
            reader.try_next(),
            Err(ReadError::TooLarge { limit: 4 })
        ));
    }

    #[tokio::test]
    async fn a_consumed_header_stays_in_the_budget_across_updates() {
        let mut reader = PackageReader::with_buffered(
            &b"abcd"[..],
            Box::new(supersocket_proto::CodecFilter::new(
                tokio_util::codec::LengthDelimitedCodec::new(),
            )),
            ReadOptions {
                max_package_length: 6,
                receive_buffer_size: 1,
            },
            BytesMut::from(&b"\0\0\0\x04"[..]),
        );
        assert!(reader.try_next().unwrap().is_none());
        assert!(reader.buffered().is_empty());

        reader.set_options(ReadOptions {
            max_package_length: 7,
            receive_buffer_size: 4,
        });

        assert!(matches!(
            reader.next().await,
            Err(ReadError::TooLarge { limit: 7 })
        ));
    }

    #[tokio::test]
    async fn buffered_small_packages_and_a_partial_tail_stay_in_order() {
        let mut reader = PackageReader::with_buffered(
            &b"ree\r\n"[..],
            Box::new(LineFilter::default()),
            ReadOptions {
                max_package_length: 8,
                ..ReadOptions::default()
            },
            BytesMut::from(&b"one\r\n123456\r\nth"[..]),
        );
        assert_eq!(reader.try_next().unwrap().unwrap().text, "one");
        assert_eq!(reader.try_next().unwrap().unwrap().text, "123456");
        assert!(reader.try_next().unwrap().is_none());
        assert_eq!(reader.next().await.unwrap().unwrap().text, "three");
        assert!(reader.next().await.unwrap().is_none());
    }

    #[test]
    fn buffered_tail_survives_filter_switches_and_into_parts() {
        let filter = LineFilter::default()
            .then_switch_to(|| Box::new(FixedSizeFilter::new(4, TextPackage::decode)));
        let mut reader = PackageReader::with_buffered(
            &b""[..],
            Box::new(filter),
            ReadOptions {
                max_package_length: 8,
                ..ReadOptions::default()
            },
            BytesMut::from(&b"go\r\n12345678tail"[..]),
        );
        assert_eq!(reader.try_next().unwrap().unwrap().text, "go");
        assert_eq!(reader.try_next().unwrap().unwrap().text, "1234");
        assert_eq!(reader.try_next().unwrap().unwrap().text, "5678");
        let (_, rest) = reader.into_parts();
        assert_eq!(&rest[..], b"tail");
    }

    #[tokio::test]
    async fn codec_eof_finishes_the_last_line_once() {
        let mut reader = PackageReader::new(
            &b"hello\nworld"[..],
            Box::new(supersocket_proto::CodecFilter::new(
                tokio_util::codec::LinesCodec::new(),
            )),
            ReadOptions::default(),
        );
        assert_eq!(reader.next().await.unwrap().as_deref(), Some("hello"));
        assert_eq!(reader.next().await.unwrap().as_deref(), Some("world"));
        assert!(reader.next().await.unwrap().is_none());
        assert!(reader.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn codec_eof_reports_truncation_and_preserves_native_filter_semantics() {
        let mut reader = PackageReader::new(
            &b"\0\0\0\x03ab"[..],
            Box::new(supersocket_proto::CodecFilter::new(
                tokio_util::codec::LengthDelimitedCodec::new(),
            )),
            ReadOptions::default(),
        );
        assert!(matches!(reader.next().await, Err(ReadError::Protocol(_))));
        let mut native = lines(&b"hello"[..], ReadOptions::default());
        assert!(native.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn eof_drains_decoder_state_even_without_buffered_bytes() {
        struct Footer(u8);

        impl tokio_util::codec::Decoder for Footer {
            type Item = u8;
            type Error = io::Error;

            fn decode(&mut self, _: &mut BytesMut) -> io::Result<Option<u8>> {
                Ok(None)
            }

            fn decode_eof(&mut self, buf: &mut BytesMut) -> io::Result<Option<u8>> {
                assert!(buf.is_empty());
                self.0 += 1;
                assert!(self.0 <= 3, "polled after decoder finished");
                Ok((self.0 < 3).then_some(self.0))
            }
        }

        let mut reader = PackageReader::new(
            tokio::io::empty(),
            Box::new(supersocket_proto::CodecFilter::new(Footer(0))),
            ReadOptions::default(),
        );
        assert_eq!(reader.fill().await.unwrap(), 0);
        assert!(reader.is_eof());
        assert_eq!(reader.try_next().unwrap(), Some(1));
        assert_eq!(reader.next().await.unwrap(), Some(2));
        assert_eq!(reader.next().await.unwrap(), None);
        assert_eq!(reader.fill().await.unwrap(), 0);
        assert_eq!(reader.try_next().unwrap(), None);
    }

    #[tokio::test]
    async fn eof_finalizes_a_wrapped_codec_before_switching() {
        let codec = supersocket_proto::CodecFilter::new(tokio_util::codec::LinesCodec::new());
        let mut reader = PackageReader::new(
            &b"last"[..],
            Box::new(codec.then_switch_to(|| {
                Box::new(supersocket_proto::CodecFilter::new(
                    tokio_util::codec::LinesCodec::new(),
                ))
            })),
            ReadOptions::default(),
        );
        assert_eq!(reader.next().await.unwrap().as_deref(), Some("last"));
        assert!(reader.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn eof_switch_preserves_complete_frames_for_the_next_filter() {
        struct First;

        impl PipelineFilter for First {
            type Package = u8;

            fn filter(&mut self, _: &mut BytesMut) -> Result<Option<u8>, ProtocolError> {
                Ok(None)
            }

            fn filter_eof(&mut self, buf: &mut BytesMut) -> Result<Option<u8>, ProtocolError> {
                Ok(Some(buf.split_to(1)[0]))
            }
        }

        let filter = First.then_switch_to(|| Box::new(FixedSizeFilter::new(1, |b| Ok(b[0]))));
        let mut reader = PackageReader::new(&b"ABC"[..], Box::new(filter), ReadOptions::default());
        for byte in b"ABC" {
            assert_eq!(reader.next().await.unwrap(), Some(*byte));
        }
        assert!(reader.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn consumed_headers_count_towards_the_package_limit() {
        let wire: &[u8] = b"\0\0\0\x08abcdefgh";
        let mut reader = PackageReader::new(
            wire,
            Box::new(supersocket_proto::CodecFilter::new(
                tokio_util::codec::LengthDelimitedCodec::new(),
            )),
            ReadOptions {
                max_package_length: 8,
                receive_buffer_size: 2,
            },
        );
        assert!(matches!(
            reader.next().await,
            Err(ReadError::TooLarge { limit: 8 })
        ));
    }

    #[tokio::test]
    async fn consumed_header_budget_resets_after_each_package() {
        let mut reader = PackageReader::with_buffered(
            &b"abcd\0\0\0\x01z"[..],
            Box::new(supersocket_proto::CodecFilter::new(
                tokio_util::codec::LengthDelimitedCodec::new(),
            )),
            ReadOptions {
                max_package_length: 8,
                receive_buffer_size: 2,
            },
            BytesMut::from(&b"\0\0\0\x04"[..]),
        );
        assert!(reader.try_next().unwrap().is_none());
        assert_eq!(&reader.next().await.unwrap().unwrap()[..], b"abcd");
        assert_eq!(&reader.next().await.unwrap().unwrap()[..], b"z");
        assert!(reader.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn switching_filters_without_a_package_resets_the_byte_budget() {
        struct Prelude(bool);

        impl PipelineFilter for Prelude {
            type Package = TextPackage;

            fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<TextPackage>, ProtocolError> {
                if buf.len() >= 4 {
                    let prefix = buf.split_to(4);
                    assert_eq!(&prefix[..], b"HEAD");
                    self.0 = true;
                }
                Ok(None)
            }

            fn next_filter(&mut self) -> Option<BoxFilter<TextPackage>> {
                self.0
                    .then(|| Box::new(LineFilter::default()) as BoxFilter<TextPackage>)
            }
        }

        let mut reader = PackageReader::with_buffered(
            &b""[..],
            Box::new(Prelude(false)),
            ReadOptions {
                max_package_length: 8,
                receive_buffer_size: 2,
            },
            BytesMut::from(&b"HEADabcdef\r\n"[..]),
        );
        assert_eq!(reader.next().await.unwrap().unwrap().text, "abcdef");
        assert!(reader.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn returns_unconsumed_bytes() {
        let data: &[u8] = b"first\r\nleft over";
        let mut reader = lines(data, ReadOptions::default());
        assert_eq!(reader.next().await.unwrap().unwrap().text, "first");
        let (_, rest) = reader.into_parts();
        assert_eq!(&rest[..], b"left over");
    }
}
