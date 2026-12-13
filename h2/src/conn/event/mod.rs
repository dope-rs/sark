use std::{convert, ops::Deref};

use o3::{
    alloc,
    buffer::{
        self, hold, pool,
        pool::{owners, state},
        resident,
        segments::{self, queue},
        storage,
        storage::inline,
    },
    mem,
};
use sark_core::http::{
    field::metadata::{
        block,
        hpack::decode,
        section::{self, rules, state::decode::Head},
    },
    owner::{self, cause},
};
use sark_core::{
    life::{self, exchange, owners::Projection, session},
    manifold::stream::Boundary,
    route::fault::Full,
};

use crate::{
    conn::{self, ingress::input, outputs::payloads},
    frame,
    frame::numbers,
    stream,
};

mod buf;

pub use buf::Buf;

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

pub enum Event<
    'd,
    R: block::Initial,
    P: section::Policy = rules::RetainRaw,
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
        stream_id: crate::Key,
        head: Head<P, R>,
        boundary: Boundary,
    },
    Trailers {
        stream_id: crate::Key,
        head: Head<P, ()>,
        boundary: Boundary,
    },
    Data {
        stream_id: crate::Key,
        data: DataPayload<'d>,
        boundary: Boundary,
    },
    StreamReset {
        stream_id: crate::Key,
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
        promised_stream_id: crate::Key,
        head: Head<P, ()>,
    },
}

#[doc(hidden)]
/// Copyable lifecycle metadata emitted after the retained owner is released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retirement {
    /// Exact generational stream owner of the retained DATA range.
    pub stream_id: crate::Key,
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
    pub fn release<C: Copy, M: life::Mode<C, crate::Key>>(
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

type Data<'d> = segments::raw::Data<'d, convert::Infallible, convert::Infallible>;
type Permit = pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>;

#[derive(Debug)]
pub struct DataPayload<'d> {
    bytes: segments::raw::Retained<'d>,
    permit: Permit,
}

/// Cardinality admission for a DATA payload array: zero or one element.
pub trait AtMostOne {}

impl AtMostOne for [(); 0] {}
impl AtMostOne for [(); 1] {}

pub(in crate::conn) struct Payloads<'d> {
    permits: pool::Pool<state::Uninit, owners::Plain<pool::Width<1>>>,
    pub(in crate::conn) segments: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
}

impl<'d> Payloads<'d> {
    pub(in crate::conn) fn try_new(plan: input::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            permits: pool::Pool::try_from(plan.permits)?,
            segments: segments::raw::Header::try_new(plan.segments)?,
        })
    }

    pub(in crate::conn) fn try_retain<
        C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    >(
        &self,
        bytes: queue::Slice<'_, C>,
        policy: &hold::Retention<C>,
    ) -> Result<DataPayload<'d>, conn::Error> {
        let permit = self.try_permit()?;
        let bytes = self
            .segments
            .try_bound(&bytes, policy, crate::INGRESS_RETENTION)?;
        Ok(DataPayload { bytes, permit })
    }

    pub(in crate::conn) fn try_scoped<S: hold::raw::Retain<'d> + ?Sized>(
        &self,
        view: buffer::View<'_, S>,
        budget: &resident::Budget<'d, S::Payer>,
    ) -> Result<DataPayload<'d>, conn::Error> {
        let permit = self.try_permit()?;
        let bytes =
            self.segments
                .try_retain::<S, conn::Error>(view, *budget, crate::INGRESS_RETENTION)?;
        Ok(DataPayload { bytes, permit })
    }

    fn try_permit(&self) -> Result<Permit, conn::Error> {
        let Some(permit) = self.permits.acquire() else {
            return Err(conn::Error::PayloadFull(Full::slots(self.permits.slots())));
        };
        Ok(permit.freeze())
    }
}

impl<'d> DataPayload<'d> {
    pub fn discard(self) {
        drop(self);
    }

    pub(crate) fn take_source(&mut self) -> Option<Data<'d>> {
        self.bytes.take()
    }

    pub(crate) fn into_parts(mut self) -> (Option<Data<'d>>, Permit) {
        (self.take_source(), self.permit)
    }

    pub fn copy_prefix<const CAP: usize, L: buffer::raw::Length>(
        &mut self,
        bytes: &mut inline::Bytes<CAP, L>,
    ) {
        self.bytes.copy_prefix(bytes);
    }

    pub fn move_prefix(
        &mut self,
        target: &mut segments::raw::Retained<'d, true>,
        first: &segments::raw::Inbox<'d>,
        limit: usize,
    ) -> Result<usize, segments::Error> {
        self.bytes.try_move(target, first, limit)
    }
}

impl<'d> Deref for DataPayload<'d> {
    type Target = segments::raw::Retained<'d>;

    fn deref(&self) -> &Self::Target {
        &self.bytes
    }
}
