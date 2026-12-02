use std::convert;

use o3::buffer::{hold, pool, pool::owners, segments};
use sark_core::manifold::stream::Boundary;
use sark_http::field::metadata::{
    block,
    hpack::decode,
    packed,
    section::{
        rules,
        state::{RetainedHead, Selected},
    },
};

use crate::{conn::outputs::payloads, frame, frame::numbers, stream};

/// Smallest contiguous prefix owner that can always join one retained DATA
/// body without first consuming protocol state.
#[doc(hidden)]
pub const MIN_RETAINED_WRITE_PREFIX_CAPACITY: usize = frame::HEADER_LEN + payloads::INLINE_PREFIX;

pub use crate::conn::machine::ready::Incoming as Ready;

pub type Permit = pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>;

/// Exact header admission and semantic validation that rejected a stream.
#[derive(Clone, Copy, Debug)]
pub struct Rejected {
    pub admit: decode::Admission,
    pub sealed: block::Validation,
    pub finished: block::Validation,
}

const _: () = assert!(size_of::<Option<Rejected>>() == 3);

#[derive(Debug)]
pub enum Event<
    'd,
    R: crate::Role,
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
    Head {
        stream_id: stream::Key,
        head: RetainedHead<B, S, R>,
        boundary: Boundary,
    },
    Trailers {
        stream_id: stream::Key,
        head: RetainedHead<B, S, ()>,
        boundary: Boundary,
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
        head: RetainedHead<B, S, ()>,
    },
}

impl<'d, S, B, E: Evidence, R: crate::Role> From<(stream::Key, Boundary, RetainedHead<B, S, R>)>
    for Event<'d, R, S, B, E>
{
    fn from((stream_id, boundary, head): (stream::Key, Boundary, RetainedHead<B, S, R>)) -> Self {
        Self::Head {
            stream_id,
            head,
            boundary,
        }
    }
}

impl<'d, S, B, E: Evidence, R: crate::Role> From<(stream::Key, Boundary, RetainedHead<B, S, ()>)>
    for Event<'d, R, S, B, E>
{
    fn from((stream_id, boundary, head): (stream::Key, Boundary, RetainedHead<B, S, ()>)) -> Self {
        Self::Trailers {
            stream_id,
            head,
            boundary,
        }
    }
}

#[must_use = "the returned write owns bytes removed from the connection"]
pub enum Write<'d, E = Retirement> {
    Buffered(usize),
    Owned {
        stream_id: stream::Key,
        prefix_len: usize,
        body: segments::raw::Data<'d, (), convert::Infallible>,
    },
    Split {
        /// Canonical ownership charge minted by the H2 ledger at the exact
        /// staging-to-transport handoff.
        #[doc(hidden)]
        write: E,
        prefix_len: usize,
        body: segments::raw::Data<'d, (), convert::Infallible>,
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
    fn new(
        stream: stream::Key,
        bytes: usize,
        body: &segments::raw::Data<'_, (), convert::Infallible>,
    ) -> Self;
}

impl Receipt for () {
    fn new(_: stream::Key, _: usize, _: &segments::raw::Data<'_, (), convert::Infallible>) {}
}

impl Receipt for (stream::Key, usize) {
    fn new(
        stream: stream::Key,
        bytes: usize,
        _: &segments::raw::Data<'_, (), convert::Infallible>,
    ) -> Self {
        (stream, bytes)
    }
}

impl Receipt for Retirement {
    fn new(
        stream: stream::Key,
        _: usize,
        body: &segments::raw::Data<'_, (), convert::Infallible>,
    ) -> Self {
        Self::from_body(stream, body)
    }
}

impl Retirement {
    pub(crate) fn from_body(
        stream: stream::Key,
        body: &segments::raw::Data<'_, (), convert::Infallible>,
    ) -> Self {
        Self {
            stream_id: stream,
            charge: body.charge(),
        }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Ignore>() == 0);
    assert!(core::mem::size_of::<Option<convert::Infallible>>() == 0);
};

#[derive(Debug)]
pub struct Buf<'d> {
    pub(in crate::conn) root: std::mem::MaybeUninit<
        o3::mem::raw::Owner<
            o3::buffer::segments::raw::Header<
                o3::buffer::storage::NonEmpty<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
            >,
        >,
    >,
    pub(in crate::conn) key: o3::buffer::segments::raw::Key,
}

#[derive(Debug)]
pub struct DataPayload<'d> {
    pub(in crate::conn) bytes: Buf<'d>,
    pub(in crate::conn) permit: Permit,
}

pub mod raw;
