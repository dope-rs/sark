//! Fiber-free HTTP/1 framing, batching, and transport-independent decisions.

use o3::buffer::bytes::window::Snapshot;
use std::{convert::Infallible, mem, num::NonZero, ops};

use o3::buffer::{self, bytes::scope, storage, write::consume::Consume};
use sark_http::{
    h1,
    payload::{fixed, response::dispatch},
};
use storage::range;
use wire::{InputError, recv::BODY_CAPACITY};

pub mod pump;
pub mod route;
pub mod server;
pub mod session;
pub mod switch;
pub mod wire;

pub use sark_ws;

type Counted<S, K> = (S, <S as dispatch::Extent<K>>::Count);

/// Canonical zero-copy interim response emitted only when an admitted request
/// actually suspends for body input.
pub const CONTINUE_100: fixed::Body = fixed::Body::new(h1::CONTINUE_100);

/// Maximum non-adjacent payload ranges retained by one chunked request.
pub use sark_core::body::ingress::MAX_CHUNK_PAYLOAD_RANGES;

#[derive(Clone, Copy)]
pub enum View<'a> {
    Borrowed(&'a [u8]),
    Buffered(buffer::View<'a, Snapshot<BODY_CAPACITY>>),
}

pub enum Cursor<'a, 'input> {
    Borrowed((&'a mut Snapshot<BODY_CAPACITY>, &'input [u8])),
    Buffered(&'a mut Snapshot<BODY_CAPACITY>),
}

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

    pub fn advance(&mut self, used: usize) -> Result<(), InputError> {
        let len = self.as_slice().len();
        *self = self
            .try_get(used..len)
            .map_err(|_range| InputError::Range(range::Error::new(0..used, len)))?;
        Ok(())
    }

    pub fn consume_max(&mut self, max: usize) -> usize {
        match self {
            Self::Borrowed(bytes) => {
                let used = bytes.len().min(max);
                *bytes = bytes.split_at(used).1;
                used
            }
            Self::Buffered(view) => Consume::consume_max(view, max),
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

impl Cursor<'_, '_> {
    pub fn view(&self) -> View<'_> {
        match self {
            Self::Borrowed((_, bytes)) => View::Borrowed(bytes),
            Self::Buffered(source) => View::Buffered(buffer::View::new(&**source)),
        }
    }

    pub fn advance(&mut self, used: usize) -> Result<(), InputError> {
        let len = self.as_ref().len();
        match self {
            Self::Borrowed((_, bytes)) => {
                *bytes = bytes
                    .get(used..len)
                    .ok_or_else(|| InputError::Range(range::Error::new(0..used, len)))?;
            }
            Self::Buffered(source) => {
                source
                    .try_consume(used)
                    .map_err(|_range| InputError::Range(range::Error::new(0..used, len)))?;
            }
        }
        Ok(())
    }

    pub fn consume_max(&mut self, max: usize) -> usize {
        match self {
            Self::Borrowed((_, bytes)) => {
                let used = bytes.len().min(max);
                *bytes = bytes.split_at(used).1;
                used
            }
            Self::Buffered(source) => source.consume_max(max),
        }
    }

    pub(crate) fn clear(&mut self) {
        match self {
            Self::Borrowed((source, _)) | Self::Buffered(source) => {
                **source = Snapshot::<BODY_CAPACITY>::default();
            }
        }
    }

    pub(crate) fn settle<H>(
        &mut self,
        handoff: Option<H>,
        origin: usize,
        discard: bool,
    ) -> Result<pump::Tail<H>, pump::Reject> {
        match (self, handoff) {
            (input, None) if discard => {
                input.clear();
                Ok(pump::Tail::Empty)
            }
            (Self::Buffered(source), _) => {
                if source.is_empty() {
                    **source = Snapshot::<BODY_CAPACITY>::new();
                }
                Ok(pump::Tail::Empty)
            }
            (Self::Borrowed((_, bytes)), Some(staged)) if !bytes.is_empty() => {
                Ok(pump::Tail::Handoff {
                    staged,
                    range: origin - bytes.len()..origin,
                })
            }
            (Self::Borrowed(_), Some(_)) => Ok(pump::Tail::Empty),
            (Self::Borrowed((source, bytes)), None) => {
                if let Some(len) = NonZero::new(bytes.len()) {
                    **source = Snapshot::<BODY_CAPACITY>::try_copy(bytes, len)
                        .map_err(|cause| pump::Operation::Append.reject(cause))?;
                }
                Ok(pump::Tail::Empty)
            }
        }
    }
}

impl AsRef<[u8]> for Cursor<'_, '_> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Borrowed((_, bytes)) => bytes,
            Self::Buffered(source) => (**source).as_ref(),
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
