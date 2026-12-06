use std::convert;

use o3::buffer::hold;
use sark_core::{
    life::{self, exchange, owners::Projection},
    manifold::stream::Boundary,
};
use sark_http::{
    field::metadata::{
        block,
        hpack::decode,
        packed,
        section::{
            rules,
            state::{RetainedHead, Selected},
        },
    },
    owner::{self, cause},
};

use crate::{conn::outputs::payloads, frame, frame::numbers, stream};

/// Smallest contiguous prefix owner that can always join one retained DATA
/// body without first consuming protocol state.
#[doc(hidden)]
pub const MIN_RETAINED_WRITE_PREFIX_CAPACITY: usize = frame::HEADER_LEN + payloads::INLINE_PREFIX;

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
    R: block::Initial,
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
        debug: raw::DataPayload<'d>,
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
        data: raw::DataPayload<'d>,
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

impl Retirement {
    pub fn release<C: Copy, M: life::Mode<C, stream::Key>>(
        self,
        mode: &mut M,
        conn: C,
        cause: cause::Staging,
    ) {
        Projection::new(mode).apply(owner::Effect::new(
            exchange::Id::new(conn, self.stream_id),
            self.charge,
            owner::Change::StagingReleased(cause),
        ));
    }
}

const _: () = {
    assert!(size_of::<Ignore>() == 0);
    assert!(size_of::<Option<convert::Infallible>>() == 0);
};

pub mod raw;
