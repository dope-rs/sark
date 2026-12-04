use core::num::NonZero;
use o3::buffer::storage::Shared;

use dope_net::link::egress::data;
use o3::{depot, depot::arena::slab::key};

use super::Content;
use data::position::State as _;
use o3::{
    base::Either,
    buffer::{
        self, hold, resident,
        segments::{self, scatter},
    },
};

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
            Self::Allocated(body) => body.len(),
            Self::Complete(body) => body.as_ref().len(),
            Self::Retained(body) => body.len().get(),
            Self::Frozen(body) => body.len(),
            Self::Fixed(body) => body.len(),
            Self::Stream(body) => body.len(),
        }
    }

    fn charge(&self) -> hold::Charge {
        match self {
            Self::Owned(body) => {
                hold::Charge::from_owner(body.len().get(), body.as_inner().capacity())
            }
            Self::Allocated(body) => hold::Charge::from_owner(body.len(), body.capacity()),
            Self::Complete(body) => {
                let len = body.as_ref().len();
                hold::Charge::from_owner(len, len)
            }
            Self::Retained(body) => data::raw::Payload::charge(body),
            Self::Frozen(body) => {
                hold::Charge::from_owner(body.len(), buffer::Residency::resident(body))
            }
            Self::Fixed(body) => hold::Charge::from_owner(body.len(), 0),
            Self::Stream(body) => body.charge(),
        }
    }

    fn retained(&self) -> usize {
        match self {
            Self::Owned(body) => body.as_inner().capacity(),
            Self::Allocated(body) => body.capacity(),
            Self::Complete(body) => body.as_ref().len(),
            Self::Retained(body) => data::raw::Payload::retained(body),
            Self::Frozen(body) => buffer::Residency::resident(body),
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
unsafe impl<'d, S> o3::mem::raw::Convert<Content<'d, S>> for buffer::storage::NonEmpty<Vec<u8>> {
    fn into(self) -> Content<'d, S> {
        Content::Owned(self)
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> o3::mem::raw::Convert<Content<'d, S>> for buffer::storage::Owned {
    fn into(self) -> Content<'d, S> {
        Content::Allocated(self)
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> o3::mem::raw::Convert<Content<'d, S>> for buffer::storage::Exact {
    fn into(self) -> Content<'d, S> {
        Content::Complete(self)
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> o3::mem::raw::Convert<Content<'d, S>>
    for buffer::storage::NonEmpty<buffer::storage::Shared>
{
    fn into(self) -> Content<'d, S> {
        Content::Retained(segments::raw::Data::from(buffer::storage::NonEmpty::<
            Shared<resident::State<'d>>,
        >::from(self)))
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> o3::mem::raw::Convert<Content<'d, S>> for sark_http::payload::compress::Frozen {
    fn into(self) -> Content<'d, S> {
        Content::Frozen(self)
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> o3::mem::raw::Convert<Content<'d, S>> for sark_http::payload::fixed::Body<'d> {
    fn into(self) -> Content<'d, S> {
        Content::Fixed(self)
    }
}

// SAFETY: the variant retains the exact owner, range, charge, and lifetime.
unsafe impl<'d, S> o3::mem::raw::Convert<Content<'d, S>> for segments::raw::Data<'d> {
    fn into(self) -> Content<'d, S> {
        Content::Retained(self)
    }
}

// SAFETY: the existing conversion preserves the owner, range, charge, and lifetime.
unsafe impl<'d, S> o3::mem::raw::Convert<Content<'d, S>>
    for segments::raw::Data<'d, (), core::convert::Infallible>
{
    fn into(self) -> Content<'d, S> {
        Content::Retained(segments::raw::Data::from(self))
    }
}

// SAFETY: the same immutable slice and zero resident charge are retained.
unsafe impl<'d, S> o3::mem::raw::Convert<Content<'d, S>> for &'d [u8] {
    fn into(self) -> Content<'d, S> {
        Content::Fixed(sark_http::payload::fixed::Body::new(self))
    }
}
