use o3::buffer::storage::Shared;
use crate::server::response::raw::{self, Inline};
use o3::buffer::{hold, resident, segments, storage::NonEmpty};

#[doc(hidden)]
#[repr(u8)]
pub enum Pending<'d> {
    Empty = 0,
    Inline(Inline) = raw::INLINE_TAG,
    Retained(segments::raw::Data<'d, (), core::convert::Infallible>) = 2,
}

impl<'d> Pending<'d> {
    pub(super) const fn empty() -> Self {
        Self::Empty
    }

    pub(in crate::server) fn single(body: NonEmpty<Shared<resident::State<'d>>>) -> Self {
        Self::Retained(segments::raw::Data::from(body))
    }

    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Retained(body) => body.len().get(),
            Self::Inline(body) => body.len(),
            Self::Empty => 0,
        }
    }

    #[doc(hidden)]
    pub fn retention(&self) -> hold::Charge {
        match self {
            Self::Retained(body) => body.charge(),
            Self::Inline(body) => hold::Charge::from_commit(body.len(), 0, 0),
            Self::Empty => hold::Charge::default(),
        }
    }
}
