use std::mem;

use dope::core::Errno;
use o3::{
    alloc,
    buffer::{
        storage::inline,
        write::{self, Reserved, Sink, Staged},
    },
    depot::heap::packed,
};
use sark_core::http::{
    field::{
        self,
        metadata::{block::encode::Lines, strings},
    },
    payload::compress::dynamic::{hash, mode, plan},
};

use crate::{
    frame, qpack,
    qpack::{dynamics, ledger, stream},
};

mod capacity;
mod delta;
mod error;
mod output;
mod section;
mod state;

pub(crate) use capacity::Capacity;
pub(crate) use delta::{Delta, Journal};
pub use error::Error;
pub(crate) use output::Output;
pub(crate) use section::{Peer, Section};
pub(crate) use state::State;
pub(super) use state::Tracking;

pub struct Encoder {
    state: State,
    pending: frame::Prefix,
}

/// An encoded field section and the exact QPACK state delta it depends on.
/// Dropping it leaves the committed encoder unchanged.
pub(crate) struct Prepared<'a, C = ()> {
    section: qpack::Section,
    commit: Commit<'a>,
    identity: C,
}

struct Encoding<'a> {
    section: qpack::Section,
    cache: &'a mut Vec<u8>,
}

pub(crate) struct Commit<'a> {
    pub(in crate::qpack::encoder) tracking: Option<ledger::Tracked<'a>>,
    pub(in crate::qpack::encoder) section: &'a mut Vec<u8>,
    pub(in crate::qpack::encoder) delta: Option<Journal<'a>>,
}

impl Encoder {
    const DEFAULT_OUTSTANDING_SECTIONS: usize = 1024;

    /// Creates a static-only encoder without allocating or acquiring entropy.
    pub fn new() -> Self {
        Self {
            state: State::new(Tracking::Disabled),
            pending: frame::Prefix::Inline(inline::Bytes::new()),
        }
    }

    pub fn try_table(table: usize) -> Result<Self, BuildError> {
        Self::try_bounded(table, Self::DEFAULT_OUTSTANDING_SECTIONS)
    }

    /// Creates an active dynamic encoder with fixed table and section bounds.
    /// The initial capacity instruction is returned by [`Self::take_wire`].
    pub fn try_bounded(table: usize, sections: usize) -> Result<Self, BuildError> {
        let plan = plan::Plan::<mode::Direct>::new(table).map_err(BuildError::Table)?;
        let sections = packed::Plan::try_new(sections)?;
        let seed = hash::Seed::try_acquire().map_err(BuildError::Entropy)?;
        let capacity = Capacity::new(table);
        Ok(Self {
            state: State::new(Tracking::Active {
                table: dynamics::Table::try_new(plan, table, seed)
                    .map_err(BuildError::Allocation)?,
                ledger: sections.allocate(()).map_err(BuildError::Allocation)?,
            }),
            pending: frame::Prefix::Inline(capacity.pack()),
        })
    }

    pub fn set_encoding(&mut self, encoding: strings::Encoding) {
        self.state.encoding = encoding;
    }

    pub fn set_blocked(&mut self, blocked: u64) {
        self.state.set_blocked(blocked);
    }

    pub fn take_wire(&mut self) -> frame::Prefix {
        mem::replace(
            &mut self.pending,
            frame::Prefix::Inline(inline::Bytes::new()),
        )
    }

    /// Applies decoder feedback. Cancellation releases current references;
    /// the caller owns application stream closure.
    pub fn ingest(&mut self, buf: &[u8]) -> Result<usize, stream::Error> {
        let mut tail = buf;
        while let Some(step) = stream::Instruction::take(&mut tail)? {
            match step {
                stream::Instruction::SectionAcknowledgment { stream_id: id } => {
                    self.state.acknowledge(id)?;
                }
                stream::Instruction::StreamCancellation { stream_id: id } => self.state.cancel(id),
                stream::Instruction::InsertCountIncrement { increment: delta } => {
                    self.state.increment(delta)?.commit(None)?;
                }
            }
        }
        Ok(buf.len() - tail.len())
    }

    /// Writes a field section under its HTTP/3 stream identity.
    pub fn encode<S: field::Source>(
        &mut self,
        stream: u64,
        fields: S,
        out: &mut Vec<u8>,
    ) -> Result<(), Error> {
        let prepared = Prepared::prepare(&mut self.state, stream, fields, ())?;
        let len = prepared.section.encoded_len();
        let out = match Reserved::try_grow(out, len) {
            Ok(out) => out,
            Err(error) => {
                prepared.discard();
                return Err(error.into());
            }
        };
        prepared.commit(&mut self.pending)?.write(out)
    }

    /// Encodes a field section under its HTTP/3 stream identity so QPACK
    /// acknowledgments and cancellations release exactly its references.
    pub fn encode_for<S: field::Source>(
        &mut self,
        stream: u64,
        fields: S,
    ) -> Result<qpack::Section, Error> {
        let prepared = Prepared::prepare(&mut self.state, stream, fields, ())?;
        Ok(prepared.commit(&mut self.pending)?.into_section())
    }
}

impl Default for Encoder {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
pub enum BuildError {
    Entropy(Errno),
    Table(plan::Error),
    SectionCapacity {
        requested: usize,
    },
    SectionPlane {
        offset: usize,
        capacity: usize,
        width: usize,
    },
    SectionLength {
        len: usize,
    },
    SectionOverflow(alloc::Overflow),
    Allocation(alloc::Error),
}

impl From<packed::Error> for BuildError {
    fn from(error: packed::Error) -> Self {
        match error {
            packed::Error::Capacity(error) => Self::SectionCapacity {
                requested: error.requested(),
            },
            packed::Error::Plane {
                offset,
                capacity,
                width,
            } => Self::SectionPlane {
                offset,
                capacity,
                width,
            },
            packed::Error::Length { len } => Self::SectionLength { len },
            packed::Error::Overflow(error) => Self::SectionOverflow(error),
        }
    }
}

impl<'a, C> Prepared<'a, C> {
    pub(crate) fn prepare<S: field::Source>(
        encoder: &'a mut State,
        stream: u64,
        source: S,
        identity: C,
    ) -> Result<Self, Error>
    where
        C: section::Capture,
    {
        let mut section = Section::new(encoder, stream, identity);
        match section.emit(source) {
            Ok(()) => Ok(section.finish()),
            Err(error) => {
                section.discard();
                Err(error)
            }
        }
    }

    pub(crate) fn into_parts(self) -> (qpack::Section, Commit<'a>, C) {
        (self.section, self.commit, self.identity)
    }
}

impl<'a> Prepared<'a> {
    fn commit(self, pending: &mut frame::Prefix) -> Result<Encoding<'a>, Error> {
        let Self {
            section, commit, ..
        } = self;
        match commit.try_keep(pending) {
            Ok(()) => {
                let (cache, _) = commit.apply::<true>();
                Ok(Encoding { section, cache })
            }
            Err(error) => {
                commit.discard_vec(section.into_lines());
                Err(error)
            }
        }
    }

    fn discard(self) {
        self.commit.discard_vec(self.section.into_lines());
    }
}

fn recycle(cache: &mut Vec<u8>, mut lines: Vec<u8>) {
    lines.clear();
    if lines.capacity() > cache.capacity() {
        *cache = lines;
    }
}

impl Encoding<'_> {
    fn write(self, out: Reserved<'_>) -> Result<(), Error> {
        let mut out = out.into_staged();
        let result = self
            .section
            .try_prefix(&mut out)
            .and_then(|()| out.write_slice(self.section.lines()));
        let result = match result {
            Ok(()) => out
                .try_complete()
                .map(|out| {
                    out.commit();
                })
                .map_err(|error| {
                    let (expected, actual) = error.into_parts();
                    Error::WireLength {
                        expected: expected.get(),
                        actual,
                    }
                }),
            Err(error) => Err(Error::WireWrite {
                expected: out.capacity(),
                written: out.len(),
                additional: error.into_parts().0.get(),
            }),
        };
        recycle(self.cache, self.section.into_lines());
        result
    }

    fn into_section(self) -> qpack::Section {
        self.section
    }
}

impl<'a> Commit<'a> {
    pub(crate) fn wire_len(&self) -> usize {
        self.delta.as_ref().map_or(0, Journal::wire_len)
    }

    pub(crate) fn base(&self) -> u64 {
        self.delta.as_ref().map_or(0, Journal::base)
    }

    pub(crate) fn recycle(&mut self, lines: Vec<u8>) {
        recycle(self.section, lines);
    }

    fn try_keep(&self, pending: &mut frame::Prefix) -> Result<(), Error> {
        let Some(delta) = &self.delta else {
            return Ok(());
        };
        let expected = delta.wire_len();
        if let frame::Prefix::Inline(bytes) = &*pending
            && expected > bytes.available()
        {
            let required = expected
                .checked_add(bytes.len())
                .ok_or(alloc::Error::Overflow)?;
            let mut owned = alloc::Global.try_vec(required)?;
            owned.extend_from_slice(bytes.as_ref());
            *pending = frame::Prefix::Owned(owned);
        }
        match pending {
            frame::Prefix::Inline(bytes) => {
                let mut output = bytes.fit(expected);
                let mut writer = write::raw::Slice::new(output.as_mut());
                delta
                    .encode(&mut writer)
                    .map_err(|error| Error::wire(expected, error))?;
                writer.try_complete().map_err(Error::length)?;
                output.commit();
            }
            frame::Prefix::Owned(bytes) => {
                let mut writer = Staged::try_grow(bytes, expected)?;
                delta
                    .encode(&mut writer)
                    .map_err(|error| Error::wire(expected, error))?;
                writer.try_complete().map_err(Error::length)?.commit();
            }
        }
        Ok(())
    }

    /// A deferred native section remains unpublished until its output is admitted.
    pub(crate) fn apply<const VISIBLE: bool>(self) -> (&'a mut Vec<u8>, Option<ledger::Deferred>) {
        let deferred = self.tracking.map(ledger::Tracked::apply::<VISIBLE>);
        if let Some(delta) = self.delta {
            delta.apply();
        }
        (self.section, if VISIBLE { None } else { deferred })
    }

    pub(crate) fn discard(self) {
        if let Some(delta) = self.delta {
            delta.rollback();
        }
    }

    pub(crate) fn discard_vec(self, lines: Vec<u8>) {
        recycle(self.section, lines);
        self.discard();
    }
}

impl frame::Wire for Commit<'_> {
    fn encode<W: Sink>(&self, out: &mut W) -> Result<(), W::Error> {
        match &self.delta {
            Some(delta) => delta.encode(out),
            None => Ok(()),
        }
    }
}
