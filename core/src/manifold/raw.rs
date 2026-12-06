use crate::manifold::Content;
use core::{convert::Infallible, num::NonZero};
use dope_net::link::egress::data::{self, position::State as _};
use o3::{
    base::Either,
    buffer::{
        Residency, hold, resident,
        segments::{self, scatter},
        storage::{self, NonEmpty, Shared},
    },
    depot::{self, arena::slab::key},
    mem,
};
use sark_http::payload::{compress::Frozen, fixed};

/// One-word generation-bearing identity for a connection-local slot.
/// # Safety
/// `identity` is nonzero and its low word is exactly `slot`.
pub unsafe trait Key: depot::raw::Key<Raw = u64> {
    fn identity(self) -> NonZero<u64>;

    fn slot(self) -> usize {
        depot::raw::Key::index(self)
    }
}

// SAFETY: O3 slab handles store a nonzero generation above their u32 slot.
unsafe impl<Tag, const MAX: u32> Key for key::Handle<Tag, MAX> {
    fn identity(self) -> NonZero<u64> {
        self.parts().into_raw()
    }
}

// SAFETY: each variant retains its immutable bytes, charge, and cursor.
// Shared access fixes the selected owner until native retirement.
unsafe impl<'d, S: data::raw::Payload<'d>> data::raw::Payload<'d> for Content<'d, S> {
    type Position = (scatter::raw::Position, ());
    type Cursor<'a>
        = Either<
        &'a [u8],
        Either<<segments::raw::Data<'d> as data::raw::Payload<'d>>::Cursor<'a>, S::Cursor<'a>>,
    >
    where
        Self: 'a;

    fn len(&self) -> usize {
        match self {
            Self::Owned(body) => body.len().get(),
            Self::Allocated(body) => body.len().get(),
            Self::Complete(body) => body.as_ref().len(),
            Self::Retained(body) => body.len().get(),
            Self::Frozen(body) => body.len(),
            Self::Fixed(body) => body.len(),
            Self::Stream(body) => body.len(),
        }
    }

    fn charge(&self) -> hold::Charge {
        let (logical, resident) = match self {
            Self::Owned(body) => (body.len().get(), body.as_inner().capacity()),
            Self::Allocated(body) => (body.len().get(), body.as_inner().capacity()),
            Self::Complete(body) => {
                let len = body.as_ref().len();
                (len, len)
            }
            Self::Retained(body) => return body.charge(),
            Self::Frozen(body) => (body.len(), body.resident()),
            Self::Fixed(_) => return hold::Charge::default(),
            Self::Stream(body) => return body.charge(),
        };
        hold::Charge::from_owner(logical, resident)
    }

    fn retained(&self) -> usize {
        match self {
            Self::Owned(body) => body.as_inner().capacity(),
            Self::Allocated(body) => body.as_inner().capacity(),
            Self::Complete(body) => body.as_ref().len(),
            Self::Retained(body) => body.resident(),
            Self::Frozen(body) => body.resident(),
            Self::Fixed(_) => 0,
            Self::Stream(body) => body.retained(),
        }
    }

    unsafe fn resume(
        &self,
        position: &mut Self::Position,
        offset: data::Offset,
    ) -> Self::Cursor<'_> {
        let bytes = match self {
            Self::Owned(body) => body.as_ref(),
            Self::Allocated(body) => body.as_ref(),
            Self::Complete(body) => body.as_ref(),
            Self::Frozen(body) => body.as_ref(),
            Self::Fixed(body) => body.as_slice(),
            Self::Retained(body) => {
                return Either::Right(Either::Left(unsafe {
                    data::raw::Payload::resume(body, position, offset)
                }));
            }
            Self::Stream(body) => {
                return Either::Right(Either::Right(unsafe {
                    body.resume(S::Position::saved(position), offset)
                }));
            }
        };
        // SAFETY: the exact immutable owner and admitted offset bound this suffix.
        Either::Left(unsafe { bytes.get_unchecked(offset.get()..) })
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> mem::raw::Convert<Content<'d, S>> for NonEmpty<Vec<u8>> {
    fn into(self) -> Content<'d, S> {
        Content::Owned(self)
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> mem::raw::Convert<Content<'d, S>> for NonEmpty<storage::Owned> {
    fn into(self) -> Content<'d, S> {
        Content::Allocated(self)
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> mem::raw::Convert<Content<'d, S>> for storage::Exact {
    fn into(self) -> Content<'d, S> {
        Content::Complete(self)
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> mem::raw::Convert<Content<'d, S>> for NonEmpty<Shared> {
    fn into(self) -> Content<'d, S> {
        let shared = NonEmpty::<Shared<resident::State<'d>>>::from(self);
        Content::Retained(segments::raw::Data::from(shared))
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> mem::raw::Convert<Content<'d, S>> for Frozen {
    fn into(self) -> Content<'d, S> {
        Content::Frozen(self)
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> mem::raw::Convert<Content<'d, S>> for fixed::Body<'d> {
    fn into(self) -> Content<'d, S> {
        Content::Fixed(self)
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> mem::raw::Convert<Content<'d, S>> for segments::raw::Data<'d> {
    fn into(self) -> Content<'d, S> {
        Content::Retained(self)
    }
}

// SAFETY: the existing conversion preserves the owner, range, charge, and lifetime.
unsafe impl<'d, S> mem::raw::Convert<Content<'d, S>> for segments::raw::Data<'d, (), Infallible> {
    fn into(self) -> Content<'d, S> {
        Content::Retained(segments::raw::Data::from(self))
    }
}

// SAFETY: the same immutable slice and zero resident charge are retained.
unsafe impl<'d, S> mem::raw::Convert<Content<'d, S>> for &'d [u8] {
    fn into(self) -> Content<'d, S> {
        Content::Fixed(fixed::Body::new(self))
    }
}
