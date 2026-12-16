mod begin_end_mark;
#[cfg(feature = "codec")]
mod codec;
mod fixed_header;
mod fixed_size;
mod parts;
mod terminator;
mod transparent;

pub use begin_end_mark::BeginEndMarkFilter;
#[cfg(feature = "codec")]
pub use codec::CodecFilter;
pub use fixed_header::{FixedHeaderFilter, FixedHeaderProtocol};
pub use fixed_size::FixedSizeFilter;
pub use parts::{
    BoxPartReader, PackagePartReader, PackagePartsFilter, PackagePartsOptions,
    PackagePartsProtocol, PartContext, PartReaderProtocol, PartStep,
};
pub use terminator::{CommandLineFilter, LineFilter, TerminatorFilter};
pub use transparent::TransparentFilter;

/// A function that decodes the bytes of one package, used by the built-in filters.
pub type Decoder<P> = Box<dyn FnMut(bytes::Bytes) -> Result<P, crate::ProtocolError> + Send>;

#[cfg(test)]
pub(crate) mod test_util {
    use bytes::BytesMut;

    use crate::PipelineFilter;

    /// Feeds `chunks` to `filter` one by one, collecting every package, like a connection would.
    pub(crate) fn feed<F: PipelineFilter>(filter: &mut F, chunks: &[&[u8]]) -> Vec<F::Package> {
        let mut buf = BytesMut::new();
        let mut packages = Vec::new();
        for chunk in chunks {
            buf.extend_from_slice(chunk);
            while !buf.is_empty() {
                match filter.filter(&mut buf).unwrap() {
                    Some(package) => {
                        filter.reset();
                        packages.push(package);
                    }
                    None => break,
                }
            }
        }
        packages
    }
}

#[cfg(test)]
mod parts_tests {
    use bytes::{Buf, BytesMut};

    use super::test_util::feed;
    use crate::{
        BoxPartReader, PackagePartReader, PackagePartsFilter, PackagePartsOptions,
        PackagePartsProtocol, PartContext, PartStep, PipelineFilter, ProtocolError,
    };

    #[derive(Debug, Default, PartialEq, Eq)]
    struct StagedFrame {
        kind: u8,
        meta: Vec<u8>,
        payload: Vec<u8>,
    }

    #[derive(Debug)]
    enum Stage {
        Header,
        Meta(usize),
        Payload(usize),
    }

    #[derive(Default)]
    struct StagedProtocol {
        resets: usize,
        payload_len: usize,
    }

    impl PackagePartsProtocol for StagedProtocol {
        type Partial = StagedFrame;
        type Package = StagedFrame;
        type Stage = Stage;

        fn start(&mut self) -> (Self::Partial, Self::Stage) {
            (StagedFrame::default(), Stage::Header)
        }

        fn process(
            &mut self,
            stage: &mut Self::Stage,
            partial: &mut Self::Partial,
            buf: &mut BytesMut,
            ctx: &PartContext,
        ) -> Result<PartStep<Self::Stage>, ProtocolError> {
            match *stage {
                Stage::Header => {
                    if buf.len() < 3 {
                        return Ok(PartStep::NeedMore);
                    }
                    partial.kind = buf[0];
                    let meta_len = buf[1] as usize;
                    let payload_len = buf[2] as usize;
                    buf.advance(3);
                    assert_ne!(partial.kind, 255, "stage failed");
                    ctx.check_length(buf, meta_len)?;
                    self.payload_len = payload_len;
                    Ok(PartStep::Next(Stage::Meta(meta_len)))
                }
                Stage::Meta(len) => {
                    if buf.len() < len {
                        return Ok(PartStep::NeedMore);
                    }
                    partial.meta = buf.split_to(len).to_vec();
                    ctx.check_length(buf, self.payload_len)?;
                    Ok(PartStep::Next(Stage::Payload(self.payload_len)))
                }
                Stage::Payload(len) => {
                    if buf.len() < len {
                        return Ok(PartStep::NeedMore);
                    }
                    partial.payload = buf.split_to(len).to_vec();
                    Ok(PartStep::Complete)
                }
            }
        }

        fn finish(&mut self, partial: Self::Partial) -> Result<Self::Package, ProtocolError> {
            Ok(partial)
        }

        fn reset(&mut self) {
            self.resets += 1;
            self.payload_len = 0;
        }
    }

    #[test]
    fn a_declared_length_includes_the_header_read_in_the_same_step() {
        let mut filter = PackagePartsFilter::<StagedProtocol>::default().max_package_length(6);
        let mut input = BytesMut::from(&[1, 5, 0][..]);
        assert!(filter.filter(&mut input).is_err());
        assert_eq!(filter.protocol().resets, 1);
    }

    #[test]
    fn eof_discards_the_current_frame_and_its_length_budget() {
        let mut filter = PackagePartsFilter::<StagedProtocol>::default().max_package_length(8);
        let mut input = BytesMut::from(&[9, 2, 3, b'a'][..]);
        assert!(filter.filter(&mut input).unwrap().is_none());
        assert!(filter.filter_eof(&mut input).unwrap().is_none());
        assert_eq!(filter.protocol().resets, 1);
        assert_eq!(
            filter
                .filter(&mut BytesMut::from(&[2, 0, 0][..]))
                .unwrap()
                .unwrap()
                .kind,
            2
        );
    }

    #[test]
    fn panicking_stage_drops_the_partial_and_restores_the_next_frame() {
        let mut filter = PackagePartsFilter::<StagedProtocol>::default().max_package_length(3);
        let mut input = BytesMut::from(&[255, 0, 0, 1, 0, 0][..]);
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| filter.filter(&mut input)));
        assert!(result.is_err());
        assert_eq!(filter.protocol().resets, 1);
        assert_eq!(&input[..], &[1, 0, 0]);
        assert_eq!(filter.filter(&mut input).unwrap().unwrap().kind, 1);
    }

    #[test]
    fn assembles_shared_partial_package_across_stages_byte_by_byte_and_pipelined() {
        let mut wire = Vec::new();
        // Frame 1: kind=1, meta="hi", payload="world"
        wire.extend_from_slice(&[1, 2, 5, b'h', b'i', b'w', b'o', b'r', b'l', b'd']);
        // Frame 2: kind=2, empty meta, empty payload (completes across transitions on empty tail)
        wire.extend_from_slice(&[2, 0, 0]);
        // Frame 3: kind=3, empty meta, 1-byte payload
        wire.extend_from_slice(&[3, 0, 1, b'!']);

        let expected = [
            StagedFrame {
                kind: 1,
                meta: b"hi".to_vec(),
                payload: b"world".to_vec(),
            },
            StagedFrame {
                kind: 2,
                meta: Vec::new(),
                payload: Vec::new(),
            },
            StagedFrame {
                kind: 3,
                meta: Vec::new(),
                payload: b"!".to_vec(),
            },
        ];

        let chunks: Vec<&[u8]> = wire.chunks(1).collect();
        let mut filter = PackagePartsFilter::new(StagedProtocol::default());
        assert_eq!(feed(&mut filter, &chunks), expected);

        let mut filter = PackagePartsFilter::new(StagedProtocol::default());
        assert_eq!(feed(&mut filter, &[&wire]), expected);
    }

    #[test]
    fn reset_discards_partial_package_stage_and_consumed_budget() {
        let mut filter = PackagePartsFilter::with_options(
            StagedProtocol::default(),
            PackagePartsOptions::default().max_package_length(8),
        );
        let mut buf = BytesMut::from(&[9, 2, 3, b'a'][..]);
        assert!(filter.filter(&mut buf).unwrap().is_none());
        assert_eq!(&buf[..], b"a");

        buf.clear();
        filter.reset();
        assert_eq!(filter.protocol().resets, 1);

        // A fresh 8-byte frame (exact budget: 3 header + 2 meta + 3 payload) now fits.
        buf.extend_from_slice(&[7, 2, 3, b'm', b'n', b'x', b'y', b'z']);
        let frame = filter.filter(&mut buf).unwrap().unwrap();
        assert_eq!(frame.kind, 7);
        assert_eq!(frame.meta, b"mn");
        assert_eq!(frame.payload, b"xyz");
    }

    #[test]
    fn enforces_package_length_limits_without_breaking_pipelined_frames() {
        // Two pipelined 5-byte frames in a 10-byte buffer with max_package_length = 6.
        let mut filter = PackagePartsFilter::new(StagedProtocol::default()).max_package_length(6);
        let mut buf = BytesMut::from(&[1, 1, 1, b'a', b'b', 2, 0, 2, b'c', b'd'][..]);
        let first = filter.filter(&mut buf).unwrap().unwrap();
        filter.reset();
        let second = filter.filter(&mut buf).unwrap().unwrap();
        assert_eq!(first.payload, b"b");
        assert_eq!(second.payload, b"cd");
        assert!(buf.is_empty());

        // 7-byte frame (3 header + 0 meta + 4 payload) exceeds limit 6.
        let mut buf = BytesMut::from(&[1, 0, 4, b'a', b'b', b'c', b'd'][..]);
        assert!(filter.filter(&mut buf).is_err());

        // Filter that does not call ctx.check_length still fails via driver window tracking.
        struct BlindProtocol;
        impl PackagePartsProtocol for BlindProtocol {
            type Partial = Vec<u8>;
            type Package = Vec<u8>;
            type Stage = usize;

            fn start(&mut self) -> (Vec<u8>, usize) {
                (Vec::new(), 0)
            }

            fn process(
                &mut self,
                stage: &mut usize,
                partial: &mut Vec<u8>,
                buf: &mut BytesMut,
                _ctx: &PartContext,
            ) -> Result<PartStep<usize>, ProtocolError> {
                if *stage == 0 {
                    if buf.len() < 2 {
                        return Ok(PartStep::NeedMore);
                    }
                    let len = buf[1] as usize;
                    partial.push(buf[0]);
                    buf.advance(2);
                    Ok(PartStep::Next(len))
                } else {
                    if buf.len() < *stage {
                        return Ok(PartStep::NeedMore);
                    }
                    partial.extend_from_slice(&buf.split_to(*stage));
                    Ok(PartStep::Complete)
                }
            }

            fn finish(&mut self, partial: Vec<u8>) -> Result<Vec<u8>, ProtocolError> {
                Ok(partial)
            }
        }

        let mut blind = PackagePartsFilter::new(BlindProtocol).max_package_length(5);
        let mut buf = BytesMut::from(&[9, 4, b'1', b'2', b'3', b'4', b'!'][..]);
        assert!(blind.filter(&mut buf).is_err());
        // The unread bytes after the consumed 2-byte header are still intact in buf.
        assert_eq!(&buf[..], b"1234!");
    }

    #[test]
    fn rejects_stalled_stage_cycles_with_no_progress_bound() {
        struct Stalled;
        impl PackagePartsProtocol for Stalled {
            type Partial = ();
            type Package = ();
            type Stage = bool;

            fn start(&mut self) -> ((), bool) {
                ((), false)
            }

            fn process(
                &mut self,
                stage: &mut bool,
                _partial: &mut (),
                _buf: &mut BytesMut,
                _ctx: &PartContext,
            ) -> Result<PartStep<bool>, ProtocolError> {
                Ok(PartStep::Next(!*stage))
            }

            fn finish(&mut self, (): ()) -> Result<(), ProtocolError> {
                Ok(())
            }
        }

        let mut filter = PackagePartsFilter::new(Stalled).max_transitions(4);
        let mut buf = BytesMut::from(&b"x"[..]);
        let err = filter.filter(&mut buf).unwrap_err();
        assert!(err.message().contains("progress") || err.message().contains("transition"));
    }

    #[test]
    fn composable_part_readers_are_reused_across_protocols() {
        trait HasParts: Send + 'static {
            fn set_tag(&mut self, tag: u8);
            fn set_body(&mut self, body: Vec<u8>);
        }

        struct TagPart;
        impl<T: HasParts> PackagePartReader<T> for TagPart {
            fn read_part(
                &mut self,
                partial: &mut T,
                buf: &mut BytesMut,
                ctx: &PartContext,
            ) -> Result<PartStep<BoxPartReader<T>>, ProtocolError> {
                if buf.len() < 2 {
                    return Ok(PartStep::NeedMore);
                }
                partial.set_tag(buf[0]);
                let len = buf[1] as usize;
                buf.advance(2);
                ctx.check_length(buf, len)?;
                Ok(PartStep::Next(Box::new(BodyPart(len))))
            }
        }

        struct BodyPart(usize);
        impl<T: HasParts> PackagePartReader<T> for BodyPart {
            fn read_part(
                &mut self,
                partial: &mut T,
                buf: &mut BytesMut,
                _ctx: &PartContext,
            ) -> Result<PartStep<BoxPartReader<T>>, ProtocolError> {
                if buf.len() < self.0 {
                    return Ok(PartStep::NeedMore);
                }
                partial.set_body(buf.split_to(self.0).to_vec());
                Ok(PartStep::Complete)
            }
        }

        #[derive(Default, Debug, PartialEq, Eq)]
        struct ProtoA {
            tag: u8,
            body: Vec<u8>,
        }
        impl HasParts for ProtoA {
            fn set_tag(&mut self, tag: u8) {
                self.tag = tag;
            }
            fn set_body(&mut self, body: Vec<u8>) {
                self.body = body;
            }
        }

        #[derive(Default)]
        struct ProtoBPartial {
            tag: u8,
            body: Vec<u8>,
        }
        impl HasParts for ProtoBPartial {
            fn set_tag(&mut self, tag: u8) {
                self.tag = tag;
            }
            fn set_body(&mut self, body: Vec<u8>) {
                self.body = body;
            }
        }

        let mut filter_a = PackagePartsFilter::from_parts(
            || {
                (
                    ProtoA::default(),
                    Box::new(TagPart) as BoxPartReader<ProtoA>,
                )
            },
            Ok,
        );
        let mut filter_b = PackagePartsFilter::from_parts(
            || {
                (
                    ProtoBPartial::default(),
                    Box::new(TagPart) as BoxPartReader<ProtoBPartial>,
                )
            },
            |p| {
                String::from_utf8(p.body)
                    .map(|s| (p.tag, s))
                    .map_err(Into::into)
            },
        );

        assert_eq!(
            feed(&mut filter_a, &[&[7, 2, b'o'], b"k"]),
            [ProtoA {
                tag: 7,
                body: b"ok".to_vec()
            }]
        );
        assert_eq!(
            feed(&mut filter_b, &[&[9, 2, b'h', b'i']]),
            [(9, "hi".to_owned())]
        );
    }
}
