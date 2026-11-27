use std::convert;

use o3::{
    buffer::{hold, pool, pool::owners, segments},
    mem,
};
use sark_core::{
    manifold::stream::{Boundary, Payload, Section},
};
use sark_http::field::metadata::{
    block, packed,
    section::{
        rules,
        state::{RetainedHead, Selected},
    },
};

use crate::{conn::outputs::payloads, frame, frame::numbers, hpack::decode::limit, stream};

/// Smallest contiguous prefix owner that can always join one retained DATA
/// body without first consuming protocol state.
#[doc(hidden)]
pub const MIN_RETAINED_WRITE_PREFIX_CAPACITY: usize = frame::HEADER_LEN + payloads::INLINE_PREFIX;

pub use crate::conn::machine::ready::Incoming as Ready;

pub type Permit = pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>;

/// Exact header admission and semantic validation that rejected a stream.
#[derive(Clone, Copy, Debug)]
pub struct Rejected {
    pub admit: limit::Admission,
    pub sealed: block::Validation,
    pub finished: block::Validation,
}

const _: () = assert!(size_of::<Option<Rejected>>() == 3);

#[derive(Debug)]
pub enum Event<
    'd,
    S = Selected<rules::RetainRaw>,
    B = packed::Decoded,
    E: Evidence = Retirement,
> {
    PrefaceComplete,
    SettingsApplied,
    SettingsAck,
    Ping {
        ack: frame::Ack,
        opaque: [u8; 8],
    },
    GoAway {
        last_stream_id: stream::Id,
        error: numbers::ErrorCode,
        debug: DataPayload<'d>,
    },
    Headers {
        stream_id: stream::Key,
        head: RetainedHead<B, S, Option<block::Plan>>,
        boundary: Boundary,
        section: Section,
    },
    Data {
        stream_id: stream::Key,
        data: DataPayload<'d>,
        boundary: Boundary,
    },
    StreamReset {
        stream_id: stream::Key,
        error: numbers::ErrorCode,
        /// Retained DATA canceled atomically by this peer reset.
        #[doc(hidden)]
        retired: Option<E::Retired>,
        validation: Option<Rejected>,
    },
    /// A late peer reset retired retained DATA for a stream whose semantic
    /// state was already terminal. The owner has already been dropped by the
    /// H2 egress ledger; this is exact lifecycle evidence for that release.
    EgressRetired {
        write: E::Retired,
    },
    PushPromise {
        stream_id: stream::Id,
        promised_stream_id: stream::Key,
        head: RetainedHead<B, S, Option<block::Plan>>,
    },
}

#[must_use = "the returned write owns bytes removed from the connection"]
pub enum Write<'d, E = Retirement> {
    Buffered(usize),
    Owned {
        stream_id: stream::Key,
        prefix_len: usize,
        body: segments::Source<'d>,
    },
    Split {
        /// Canonical ownership charge minted by the H2 ledger at the exact
        /// staging-to-transport handoff.
        #[doc(hidden)]
        write: E,
        prefix_len: usize,
        body: segments::Source<'d>,
    },
}

#[doc(hidden)]
/// Copyable lifecycle metadata emitted after the retained owner is released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retirement {
    /// Exact generational stream owner of the retained DATA range.
    pub stream_id: stream::Key,
    /// Bytes projected from a retained owner. DATA headers and copied inline
    /// protocol prefixes carry no allocation owner and are excluded.
    pub charge: hold::Charge,
}

#[doc(hidden)]
pub trait Evidence: Sized {
    type Retired: PartialEq + Eq;

    #[doc(hidden)]
    const OBSERVED: bool;

    #[doc(hidden)]
    fn project(write: Retirement) -> Option<Self::Retired>;
}

impl Evidence for Retirement {
    type Retired = Self;
    const OBSERVED: bool = true;

    fn project(write: Retirement) -> Option<Self::Retired> {
        Some(write)
    }
}

#[doc(hidden)]
pub enum Ignore {}

impl Evidence for Ignore {
    type Retired = convert::Infallible;
    const OBSERVED: bool = false;

    fn project(_: Retirement) -> Option<Self::Retired> {
        None
    }
}

pub trait Receipt: Sized {
    fn new(stream: stream::Key, bytes: usize, body: &segments::Source<'_>) -> Self;
}

impl Receipt for () {
    fn new(_: stream::Key, _: usize, _: &segments::Source<'_>) {}
}

impl Receipt for (stream::Key, usize) {
    fn new(stream: stream::Key, bytes: usize, _: &segments::Source<'_>) -> Self {
        (stream, bytes)
    }
}

impl Receipt for Retirement {
    fn new(stream: stream::Key, _: usize, body: &segments::Source<'_>) -> Self {
        Self::from_body(stream, body)
    }
}

impl Retirement {
    pub(crate) fn from_body(stream: stream::Key, body: &segments::Source<'_>) -> Self {
        Self {
            stream_id: stream,
            charge: hold::Charge::from(body),
        }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Ignore>() == 0);
    assert!(core::mem::size_of::<Option<convert::Infallible>>() == 0);
};

#[derive(Debug)]
pub struct DataPayload<'d> {
    segments: segments::Source<'d>,
    permit: pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>,
}

impl<'d> DataPayload<'d> {
    #[doc(hidden)]
    pub fn new(
        segments: segments::Source<'d>,
        permit: pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>,
    ) -> Self {
        Self { segments, permit }
    }

    pub fn len(&self) -> usize {
        self.segments.len()
    }

    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    pub fn count(&self) -> segments::Count {
        self.segments.count()
    }

    pub fn contiguous(&self) -> Option<&[u8]> {
        self.segments.contiguous()
    }

    pub fn segments(&self) -> impl Iterator<Item = &[u8]> + core::iter::FusedIterator {
        self.segments.segments()
    }

    /// Moves DATA into its body, preserving both owners and the permit on rejection.
    pub fn try_append(
        mut self,
        target: &mut segments::Source<'d>,
    ) -> Result<(), mem::Rejected<Self, segments::Error>> {
        match target.try_join(&mut self.segments) {
            Ok(()) => {
                drop(self);
                Ok(())
            }
            Err(error) => Err(mem::Rejected::new(self, error)),
        }
    }

    /// Releases the retained segments before returning the pool permit.
    pub fn discard(self) {
        drop(self);
    }
}

impl<'d> Payload<'d> for DataPayload<'d> {
    type Permit = Permit;

    fn into_parts(self) -> (segments::Source<'d>, Self::Permit) {
        (self.segments, self.permit)
    }
}

impl<'d> From<DataPayload<'d>> for segments::Source<'d> {
    fn from(data: DataPayload<'d>) -> Self {
        let (segments, _) = data.into_parts();
        segments
    }
}
