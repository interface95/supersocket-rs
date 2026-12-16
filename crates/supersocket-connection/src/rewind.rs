use std::{
    fmt, io,
    pin::Pin,
    task::{Context, Poll},
};

use bytes::{Buf, Bytes};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A stream that first yields bytes already read from it, such as data a proxy sent right after
/// its handshake, then reads on from the stream. Writes go straight to the stream.
pub struct Rewind<S> {
    prefix: Bytes,
    inner: S,
}

impl<S> Rewind<S> {
    /// A stream that yields `prefix`, then what `inner` delivers.
    pub fn new(prefix: Bytes, inner: S) -> Self {
        // Even an empty slice can keep the whole handshake buffer alive.
        let prefix = if prefix.is_empty() {
            Bytes::new()
        } else {
            prefix
        };

        Self { prefix, inner }
    }

    /// The underlying stream.
    pub fn get_ref(&self) -> &S {
        &self.inner
    }
}

impl<S: fmt::Debug> fmt::Debug for Rewind<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rewind")
            .field("prefix", &self.prefix.len())
            .field("inner", &self.inner)
            .finish()
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Rewind<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !this.prefix.is_empty() {
            let length = this.prefix.len().min(buf.remaining());
            buf.put_slice(&this.prefix[..length]);
            if length == this.prefix.len() {
                this.prefix = Bytes::new();
            } else {
                this.prefix.advance(length);
            }

            return Poll::Ready(Ok(()));
        }

        Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Rewind<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::io::AsyncReadExt;

    use super::*;

    #[test]
    fn releases_an_empty_prefix_immediately() {
        let owner: Arc<[u8]> = Arc::from([]);
        let weak = Arc::downgrade(&owner);

        let stream = Rewind::new(Bytes::from_owner(owner), &b"inner"[..]);

        assert!(weak.upgrade().is_none());
        assert_eq!(*stream.get_ref(), b"inner");
    }

    #[tokio::test]
    async fn releases_the_prefix_as_soon_as_it_is_consumed() {
        let owner: Arc<[u8]> = Arc::from(&b"abc"[..]);
        let weak = Arc::downgrade(&owner);
        let mut stream = Rewind::new(Bytes::from_owner(owner), &b"de"[..]);
        let mut buf = [0; 2];

        assert_eq!(stream.read(&mut []).await.unwrap(), 0);
        assert_eq!(stream.read(&mut buf).await.unwrap(), 2);
        assert_eq!(&buf, b"ab");
        assert!(weak.upgrade().is_some());

        assert_eq!(stream.read(&mut buf).await.unwrap(), 1);
        assert_eq!(buf[0], b'c');
        assert!(weak.upgrade().is_none());

        assert_eq!(stream.read(&mut buf).await.unwrap(), 2);
        assert_eq!(&buf, b"de");
    }

    #[tokio::test]
    async fn yields_the_prefix_first() {
        let inner: &[u8] = b" world";
        let mut stream = Rewind::new(Bytes::from_static(b"hello"), inner);
        let mut text = String::new();
        stream.read_to_string(&mut text).await.unwrap();
        assert_eq!(text, "hello world");
    }
}
