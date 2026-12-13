//! Fiber-free HTTP/1 framing, batching, and transport-independent decisions.

use dope::manifold::network::{
    conn::egress::exec,
    listener::conn::{self, write},
};
use o3::buffer::bytes::window::{self, Snapshot};
use std::{convert::Infallible, mem, num::NonZero, ops};

use dope::net::link::egress::data;
use o3::buffer::{self, bytes::scope, pool, storage};
use sark_core::http::payload::{compress::Gzip, fixed, response::dispatch};
use storage::range;
use wire::{InputError, recv::BODY_CAPACITY};

pub mod http;
pub mod pump;
pub mod server;
pub mod session;
pub mod switch;
pub mod wire;

pub use sark_ws;

type Slots = pool::Fixed<{ Gzip::SLOTS.get() }, { Gzip::CAPACITY.get() }>;
type Content<'d, S> = data::Content<'d, S, Slots>;
type Bound<'d, X> = <<X as conn::Spec<'d>>::Mode as exec::Mode>::Bound;
type Egress<'turn, 'a, 'w, 'd, X, G = Bound<'d, X>> = write::Turn<'turn, 'a, 'w, 'd, X, G, true>;

type Counted<S, K> = (S, <S as dispatch::Extent<K>>::Count);

/// Canonical zero-copy interim response emitted only when an admitted request
/// actually suspends for body input.
pub const CONTINUE_100: fixed::Body = fixed::Body::new(http::CONTINUE_100);

/// Maximum non-adjacent payload ranges retained by one chunked request.
pub use sark_core::body::ingress::MAX_CHUNK_PAYLOAD_RANGES;

#[derive(Clone, Copy)]
pub enum View<'a> {
    Borrowed(&'a [u8]),
    Buffered(buffer::View<'a, Snapshot<BODY_CAPACITY>>),
}

type Cursor<'a, 'input> = window::Cursor<'a, 'input, BODY_CAPACITY>;

impl<'a> View<'a> {
    pub fn as_slice(&self) -> &'a [u8] {
        match self {
            Self::Borrowed(bytes) => bytes,
            Self::Buffered(view) => view.as_slice(),
        }
    }

    pub fn try_get(&self, range: ops::Range<usize>) -> Result<Self, range::Error> {
        match self {
            Self::Borrowed(bytes) => Ok(Self::Borrowed(
                bytes
                    .get(range.clone())
                    .ok_or_else(|| range::Error::new(range, bytes.len()))?,
            )),
            Self::Buffered(view) => Ok(Self::Buffered(view.try_get(range)?)),
        }
    }

    pub(crate) fn try_retain(self) -> Result<storage::Shared, InputError> {
        match self {
            Self::Borrowed(bytes) => storage::Shared::try_copy(bytes).map_err(InputError::Storage),
            Self::Buffered(view) => view.try_retain().map_err(InputError::Share),
        }
    }

    pub fn try_prefix(self, len: usize) -> Result<storage::Shared, InputError> {
        self.try_get(0..len)
            .map_err(InputError::Range)?
            .try_retain()
    }
}

fn clear(input: &mut Cursor<'_, '_>) {
    let (Cursor::Borrowed((source, _)) | Cursor::Buffered(source)) = input;
    **source = Snapshot::default();
}

fn settle<H>(
    input: &mut Cursor<'_, '_>,
    handoff: Option<H>,
    origin: usize,
    discard: bool,
) -> Result<pump::Tail<H>, pump::Reject> {
    match (input, handoff) {
        (input, None) if discard => {
            clear(input);
            Ok(pump::Tail::Empty)
        }
        (Cursor::Buffered(source), _) => {
            if source.is_empty() {
                **source = Snapshot::new();
            }
            Ok(pump::Tail::Empty)
        }
        (Cursor::Borrowed((_, bytes)), Some(staged)) if !bytes.is_empty() => {
            Ok(pump::Tail::Handoff {
                staged,
                range: origin - bytes.len()..origin,
            })
        }
        (Cursor::Borrowed(_), Some(_)) => Ok(pump::Tail::Empty),
        (Cursor::Borrowed((source, bytes)), None) => {
            if let Some(len) = NonZero::new(bytes.len()) {
                **source = Snapshot::try_copy(bytes, len)
                    .map_err(|cause| pump::Operation::Append.reject(cause))?;
            }
            Ok(pump::Tail::Empty)
        }
    }
}

impl scope::Source for View<'_> {
    type Selection = Self;

    fn select(self, bytes: &[u8]) -> Option<Self> {
        match self {
            Self::Borrowed(source) => {
                Some(Self::Borrowed(source.get(source.subslice_range(bytes)?)?))
            }
            Self::Buffered(view) => Some(Self::Buffered(view.select(bytes)?)),
        }
    }
}

impl From<Infallible> for View<'_> {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

const _: () = {
    assert!(mem::size_of::<View<'_>>() == 3 * mem::size_of::<usize>());
    assert!(mem::align_of::<View<'_>>() == mem::align_of::<usize>());
    assert!(!mem::needs_drop::<View<'_>>());
    assert!(mem::size_of::<InputError>() <= 4 * mem::size_of::<usize>());
};
