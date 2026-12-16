use std::{
    any::Any,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
};

use bytes::BytesMut;

use crate::{PipelineFilter, ProtocolError};

const DEFAULT_MAX_TRANSITIONS: usize = 32;

/// Outcome of processing one stage in a [`PackagePartsFilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartStep<S> {
    /// More input bytes are required before the current stage can finish.
    NeedMore,
    /// Switch to the next stage `S` for the same in-progress partial package.
    Next(S),
    /// All stages of the current package are done; finalize and emit the package.
    Complete,
}

/// Limits enforced by a [`PackagePartsFilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackagePartsOptions {
    /// Optional maximum byte length of a single package across all stages. When `None`, only the
    /// outer reader's package limit applies.
    pub max_package_length: Option<usize>,
    /// Maximum consecutive [`PartStep::Next`] transitions allowed without consuming any bytes from
    /// the input buffer. Prevents stalled stage loops from spinning forever. Default: `32`.
    pub max_transitions: usize,
}

impl Default for PackagePartsOptions {
    fn default() -> Self {
        Self {
            max_package_length: None,
            max_transitions: DEFAULT_MAX_TRANSITIONS,
        }
    }
}

impl PackagePartsOptions {
    /// Limits each decoded package to at most `limit` bytes across all stages.
    pub fn max_package_length(mut self, limit: usize) -> Self {
        self.max_package_length = Some(limit);
        self
    }

    /// Limits consecutive zero-byte stage transitions to at most `limit`.
    pub fn max_transitions(mut self, limit: usize) -> Self {
        self.max_transitions = limit;
        self
    }
}

/// Per-step length budget view passed to stage readers of a [`PackagePartsFilter`].
#[derive(Debug, Clone, Copy)]
pub struct PartContext {
    step_len: usize,
    consumed: usize,
    max_package_length: Option<usize>,
}

impl PartContext {
    /// Bytes already consumed from the stream by earlier steps of the current partial package.
    pub fn consumed(&self) -> usize {
        self.consumed
    }

    /// Configured package length limit on this filter, if any.
    pub fn max_package_length(&self) -> Option<usize> {
        self.max_package_length
    }

    /// Remaining byte budget from the start of the current step, when a package length limit is
    /// configured.
    pub fn remaining_budget(&self) -> Option<usize> {
        self.max_package_length
            .map(|limit| limit.saturating_sub(self.consumed))
    }

    /// Checks a declared length against all bytes already consumed, including in this step.
    /// Pass the current input buffer after removing the header, and the remaining length.
    pub fn check_length(&self, buf: &BytesMut, additional: usize) -> Result<usize, ProtocolError> {
        let step = self
            .step_len
            .checked_sub(buf.len())
            .ok_or_else(|| ProtocolError::new("stage reader grew the input buffer"))?;
        let total = self
            .consumed
            .checked_add(step)
            .and_then(|used| used.checked_add(additional))
            .ok_or_else(|| ProtocolError::new("package length overflows"))?;
        if let Some(limit) = self.max_package_length {
            if total > limit {
                return Err(too_large_error(limit));
            }
        }

        Ok(total)
    }
}

/// A multi-stage framing protocol driven by [`PackagePartsFilter`], like SuperSocket's
/// `PackagePartsPipelineFilter`.
///
/// Stages mutate a shared [`Partial`](Self::Partial) state across [`PartStep::Next`] transitions
/// and [`PartStep::NeedMore`] pauses without emitting a package until [`PartStep::Complete`].
pub trait PackagePartsProtocol: Send + 'static {
    /// Shared working package assembled across stages.
    type Partial: Send + 'static;
    /// Complete package emitted once the final stage finishes.
    type Package: Send + 'static;
    /// Active stage state or reader.
    type Stage: Send + 'static;

    /// Initializes the shared partial state and first stage for a new package.
    fn start(&mut self) -> (Self::Partial, Self::Stage);

    /// Advances `stage` against `buf`, updating `partial`.
    fn process(
        &mut self,
        stage: &mut Self::Stage,
        partial: &mut Self::Partial,
        buf: &mut BytesMut,
        ctx: &PartContext,
    ) -> Result<PartStep<Self::Stage>, ProtocolError>;

    /// Finalizes `partial` into the emitted package once a stage returns [`PartStep::Complete`].
    fn finish(&mut self, partial: Self::Partial) -> Result<Self::Package, ProtocolError>;

    /// Receives per-connection state when the server installs this filter.
    fn set_context(&mut self, _state: &dyn Any) {}

    /// Clears protocol-owned per-package state when the filter resets.
    fn reset(&mut self) {}
}

/// A boxed [`PackagePartReader`], for dynamic stage transitions shared across protocols.
pub type BoxPartReader<T> = Box<dyn PackagePartReader<T>>;

/// A reusable reader for one stage of an in-progress partial package `T`, like SuperSocket's
/// `IPackagePartReader<TPackageInfo>`.
pub trait PackagePartReader<T: Send + 'static>: Send + 'static {
    /// Reads or validates the current part from `buf`, mutating `partial` and returning whether
    /// more bytes are needed, which part reader runs next, or whether the package is complete.
    fn read_part(
        &mut self,
        partial: &mut T,
        buf: &mut BytesMut,
        ctx: &PartContext,
    ) -> Result<PartStep<BoxPartReader<T>>, ProtocolError>;
}

/// Adapts a factory of [`BoxPartReader`] stages and a finalizer into a [`PackagePartsProtocol`].
pub struct PartReaderProtocol<T, P, Init, Fin> {
    init: Init,
    finish: Fin,
    _marker: std::marker::PhantomData<fn() -> (T, P)>,
}

impl<T, P, Init, Fin> PackagePartsProtocol for PartReaderProtocol<T, P, Init, Fin>
where
    T: Send + 'static,
    P: Send + 'static,
    Init: FnMut() -> (T, BoxPartReader<T>) + Send + 'static,
    Fin: FnMut(T) -> Result<P, ProtocolError> + Send + 'static,
{
    type Partial = T;
    type Package = P;
    type Stage = BoxPartReader<T>;

    fn start(&mut self) -> (T, BoxPartReader<T>) {
        (self.init)()
    }

    fn process(
        &mut self,
        stage: &mut BoxPartReader<T>,
        partial: &mut T,
        buf: &mut BytesMut,
        ctx: &PartContext,
    ) -> Result<PartStep<BoxPartReader<T>>, ProtocolError> {
        stage.read_part(partial, buf, ctx)
    }

    fn finish(&mut self, partial: T) -> Result<P, ProtocolError> {
        (self.finish)(partial)
    }
}

/// Reusable [`PipelineFilter`] driver that assembles a package across multiple stages while
/// enforcing length budgets and zero-progress transition bounds.
pub struct PackagePartsFilter<T: PackagePartsProtocol> {
    protocol: T,
    options: PackagePartsOptions,
    current: Option<(T::Partial, T::Stage)>,
    consumed: usize,
}

impl<T: PackagePartsProtocol + Default> Default for PackagePartsFilter<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: PackagePartsProtocol> PackagePartsFilter<T> {
    /// Creates a multi-stage filter for `protocol` with default options.
    pub fn new(protocol: T) -> Self {
        Self::with_options(protocol, PackagePartsOptions::default())
    }

    /// Creates a multi-stage filter for `protocol` with `options`.
    pub fn with_options(protocol: T, options: PackagePartsOptions) -> Self {
        Self {
            protocol,
            options,
            current: None,
            consumed: 0,
        }
    }

    /// Limits each decoded package to at most `limit` bytes across all stages.
    pub fn max_package_length(mut self, limit: usize) -> Self {
        self.options.max_package_length = Some(limit);
        self
    }

    /// Limits consecutive zero-byte stage transitions to at most `limit`.
    pub fn max_transitions(mut self, limit: usize) -> Self {
        self.options.max_transitions = limit;
        self
    }

    /// The options enforcing length and transition bounds on this driver.
    pub fn options(&self) -> PackagePartsOptions {
        self.options
    }

    /// The underlying multi-stage protocol.
    pub fn protocol(&self) -> &T {
        &self.protocol
    }

    /// Mutable access to the underlying multi-stage protocol.
    pub fn protocol_mut(&mut self) -> &mut T {
        &mut self.protocol
    }

    fn clear_partial(&mut self) {
        self.current = None;
        self.consumed = 0;
    }

    fn abort(&mut self) {
        self.clear_partial();
        self.protocol.reset();
    }
}

impl<T, P, Init, Fin> PackagePartsFilter<PartReaderProtocol<T, P, Init, Fin>>
where
    T: Send + 'static,
    P: Send + 'static,
    Init: FnMut() -> (T, BoxPartReader<T>) + Send + 'static,
    Fin: FnMut(T) -> Result<P, ProtocolError> + Send + 'static,
{
    /// Creates a multi-stage filter driven by boxed [`PackagePartReader`] stages created by `init`
    /// and finalized by `finish`.
    pub fn from_parts(init: Init, finish: Fin) -> Self {
        Self::new(PartReaderProtocol {
            init,
            finish,
            _marker: std::marker::PhantomData,
        })
    }
}

struct WindowGuard<'a> {
    buf: &'a mut BytesMut,
    tail: Option<BytesMut>,
}

impl<'a> WindowGuard<'a> {
    fn new(buf: &'a mut BytesMut, max_len: Option<usize>) -> Self {
        let tail = max_len.and_then(|limit| (buf.len() > limit).then(|| buf.split_off(limit)));
        Self { buf, tail }
    }
}

impl Drop for WindowGuard<'_> {
    fn drop(&mut self) {
        if let Some(tail) = self.tail.take() {
            self.buf.unsplit(tail);
        }
    }
}

impl<T: PackagePartsProtocol> PipelineFilter for PackagePartsFilter<T> {
    type Package = T::Package;

    fn set_context(&mut self, state: &dyn Any) {
        self.protocol.set_context(state);
    }

    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<T::Package>, ProtocolError> {
        if self.current.is_none() && buf.is_empty() {
            return Ok(None);
        }

        if self.current.is_none() {
            self.current = Some(self.protocol.start());
            self.consumed = 0;
        }

        let mut empty_transitions = 0usize;
        loop {
            let available = self
                .options
                .max_package_length
                .map(|limit| limit.saturating_sub(self.consumed));
            let (before, after, result) = {
                let guard = WindowGuard::new(buf, available);
                let before = guard.buf.len();
                let ctx = PartContext {
                    step_len: before,
                    consumed: self.consumed,
                    max_package_length: self.options.max_package_length,
                };
                let current = self.current.as_mut().expect("partial package initialized");
                let result = catch_unwind(AssertUnwindSafe(|| {
                    self.protocol
                        .process(&mut current.1, &mut current.0, guard.buf, &ctx)
                }));
                let after = guard.buf.len();
                (before, after, result)
            };

            let result = match result {
                Ok(result) => result,
                Err(panic) => {
                    self.abort();
                    resume_unwind(panic);
                }
            };
            if after > before {
                self.abort();
                return Err(ProtocolError::new("stage reader grew the input buffer"));
            }

            let step_consumed = before - after;
            self.consumed = self.consumed.saturating_add(step_consumed);

            let step = match result {
                Ok(step) => step,
                Err(error) => {
                    self.abort();
                    return Err(error);
                }
            };

            match step {
                PartStep::Complete => {
                    // A final stage can be empty, but the complete package must advance
                    // the stream. Otherwise the caller would decode the same input forever.
                    if self.consumed == 0 {
                        self.abort();
                        return Err(ProtocolError::new("a completed package must consume input"));
                    }
                    let (partial, _) = self.current.take().expect("partial package initialized");
                    self.consumed = 0;
                    return match self.protocol.finish(partial) {
                        Ok(package) => Ok(Some(package)),
                        Err(error) => {
                            self.protocol.reset();
                            Err(error)
                        }
                    };
                }
                PartStep::Next(next_stage) => {
                    if step_consumed == 0 {
                        if empty_transitions >= self.options.max_transitions {
                            let limit = self.options.max_transitions;
                            self.abort();
                            return Err(ProtocolError::new(format!(
                                "stage transitions exceeded {limit} steps without progress"
                            )));
                        }

                        empty_transitions += 1;
                    } else {
                        empty_transitions = 0;
                    }

                    self.current
                        .as_mut()
                        .expect("partial package initialized")
                        .1 = next_stage;
                }
                PartStep::NeedMore => {
                    if let Some(limit) = self.options.max_package_length {
                        if after >= limit.saturating_sub(self.consumed) {
                            self.abort();
                            return Err(too_large_error(limit));
                        }
                    }

                    return Ok(None);
                }
            }
        }
    }

    fn filter_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Package>, ProtocolError> {
        let package = self.filter(buf)?;
        if package.is_none() && self.current.is_some() {
            self.abort();
            buf.clear();
        }
        Ok(package)
    }

    fn reset(&mut self) {
        self.clear_partial();
        self.protocol.reset();
    }
}

fn too_large_error(limit: usize) -> ProtocolError {
    ProtocolError::new(format!(
        "package exceeds the maximum length of {limit} bytes"
    ))
}
