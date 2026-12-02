use std::{iter::FusedIterator, ops::ControlFlow};

use o3::buffer::{
    resident,
    segments,
    storage,
    write::{self, Sink as _},
};

use crate::{payload::owned, request::Id};

mod sealed;
pub(crate) use sealed::Sealed;

pub trait Destination<'place, 'd, S, Ranges: Copy + 'd = ()> {
    type Place;
    type Stored;

    fn empty(place: Self::Place) -> Self::Stored;
    fn owned(place: Self::Place, body: storage::NonEmpty<Vec<u8>>) -> Self::Stored;
    fn allocated(place: Self::Place, body: storage::NonEmpty<storage::Owned>) -> Self::Stored;
    fn shared<const COPIED: bool>(
        place: Self::Place,
        body: storage::NonEmpty<storage::Shared>,
    ) -> Self::Stored;
    fn retained<const INPUT: bool>(place: Self::Place, body: segments::raw::Data<'d, (), Ranges>) -> Self::Stored;
    fn fixed<const DEFERRED: bool>(
        place: Self::Place,
        body: storage::NonEmpty<&'d [u8]>,
    ) -> Self::Stored;
}

/// Statically dispatched response payload.
pub trait Body<'d, Ranges: Copy + 'd = ()>: Sized + Sealed {
    type Bound: resident::bound::Bound + 'd;
    type Prepared;

    #[doc(hidden)]
    const INLINE: bool = false;

    #[doc(hidden)]
    const BORROWS_OWNER: bool = false;

    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn as_slice(&self) -> Option<&[u8]>;

    fn segments(&self) -> impl Iterator<Item: AsRef<[u8]>> + FusedIterator {
        self.as_slice()
            .filter(|body| !<[u8]>::is_empty(body))
            .into_iter()
    }

    #[doc(hidden)]
    fn try_prepare(self) -> Result<Self::Prepared, owned::Error>;

    #[doc(hidden)]
    fn try_prepare_into<L: std::borrow::BorrowMut<usize>>(
        self,
        _: &mut write::raw::Slice<'_, L>,
    ) -> Result<ControlFlow<usize, Self::Prepared>, owned::Error> {
        <Self as Body<'d, Ranges>>::try_prepare(self).map(ControlFlow::Continue)
    }

    #[doc(hidden)]
    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        current: Option<Id<'d>>,
    ) -> D::Stored;
}

impl<'d, Ranges: Copy + 'd> Body<'d, Ranges> for [u8; 0] {
    type Bound = resident::bound::AtMost<0>;
    type Prepared = Self;

    const INLINE: bool = true;

    fn len(&self) -> usize {
        0
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self)
    }
    fn try_prepare(self) -> Result<Self, owned::Error> {
        Ok(self)
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        []: Self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        D::empty(place)
    }
}

impl<'d, Ranges: Copy + 'd, T: AsRef<[u8]> + ?Sized> Body<'d, Ranges> for &T
where
    Self: Sealed,
{
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<storage::NonEmpty<storage::Shared>>;

    const INLINE: bool = true;

    fn len(&self) -> usize {
        self.as_ref().len()
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self.as_ref())
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        let bytes = match storage::NonEmpty::try_new(self.as_ref()) {
            Ok(bytes) => bytes,
            Err(_) => return Ok(None),
        };
        storage::NonEmpty::<storage::Shared>::try_from(bytes)
            .map(Some)
            .map_err(owned::Error::Storage)
    }

    fn try_prepare_into<L: std::borrow::BorrowMut<usize>>(
        self,
        out: &mut write::raw::Slice<'_, L>,
    ) -> Result<ControlFlow<usize, Self::Prepared>, owned::Error> {
        let bytes = match storage::NonEmpty::try_new(self.as_ref()) {
            Ok(bytes) => bytes,
            Err(_) => return Ok(ControlFlow::Continue(None)),
        };
        if out.write_slice(bytes.as_ref()).is_ok() {
            return Ok(ControlFlow::Break(bytes.len().get()));
        }
        storage::NonEmpty::<storage::Shared>::try_from(bytes)
            .map(|body| ControlFlow::Continue(Some(body)))
            .map_err(owned::Error::Storage)
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        match body {
            Some(body) => D::shared::<true>(place, body),
            None => D::empty(place),
        }
    }
}

impl<'d, Ranges: Copy + 'd> Body<'d, Ranges> for Vec<u8> {
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<storage::NonEmpty<Vec<u8>>>;

    const INLINE: bool = true;

    fn len(&self) -> usize {
        self.as_slice().len()
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self.as_slice())
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        Ok(match storage::NonEmpty::try_new(self) {
            Ok(body) => Some(body),
            Err(empty) => {
                drop(empty);
                None
            }
        })
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        match body {
            Some(body) => D::owned(place, body),
            None => D::empty(place),
        }
    }
}

impl<'d, Ranges: Copy + 'd> Body<'d, Ranges> for storage::NonEmpty<Vec<u8>> {
    type Bound = resident::bound::Unbounded;
    type Prepared = Self;

    const INLINE: bool = true;

    fn len(&self) -> usize {
        storage::NonEmpty::len(self).get()
    }
    fn is_empty(&self) -> bool {
        false
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self.as_ref())
    }
    fn try_prepare(self) -> Result<Self, owned::Error> {
        Ok(self)
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        D::owned(place, body)
    }
}

impl<'d, Ranges: Copy + 'd> Body<'d, Ranges> for String {
    type Bound = resident::bound::Unbounded;
    type Prepared = <Vec<u8> as Body<'d, Ranges>>::Prepared;

    const INLINE: bool = true;

    fn len(&self) -> usize {
        String::len(self)
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self.as_bytes())
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        <Vec<u8> as Body<'d, Ranges>>::try_prepare(self.into_bytes())
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        current: Option<Id<'d>>,
    ) -> D::Stored {
        <Vec<u8> as Body<'d, Ranges>>::store::<DEFERRED_FIXED, S, D>(body, place, current)
    }
}

impl<'d, Ranges: Copy + 'd> Body<'d, Ranges> for storage::Owned {
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<storage::NonEmpty<Self>>;

    fn len(&self) -> usize {
        self.as_ref().len()
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self.as_ref())
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        Ok(match storage::NonEmpty::try_new(self) {
            Ok(body) => Some(body),
            Err(empty) => {
                drop(empty);
                None
            }
        })
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        match body {
            Some(body) => D::allocated(place, body),
            None => D::empty(place),
        }
    }
}

impl<'d, Ranges: Copy + 'd> Body<'d, Ranges> for storage::Shared {
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<storage::NonEmpty<Self>>;

    fn len(&self) -> usize {
        self.as_ref().len()
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self.as_ref())
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        Ok(match storage::NonEmpty::try_new(self) {
            Ok(body) => Some(body),
            Err(empty) => {
                drop(empty);
                None
            }
        })
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        match body {
            Some(body) => D::shared::<false>(place, body),
            None => D::empty(place),
        }
    }
}

impl<'d, Ranges: Copy + 'd> Body<'d, Ranges> for storage::Shared<resident::State<'d>> {
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<storage::NonEmpty<Self>>;

    fn len(&self) -> usize {
        self.as_ref().len()
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self.as_ref())
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        Ok(match storage::NonEmpty::try_new(self) {
            Ok(body) => Some(body),
            Err(empty) => {
                drop(empty);
                None
            }
        })
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        match body {
            Some(body) => D::retained::<false>(place, segments::raw::Data::from(body)),
            None => D::empty(place),
        }
    }
}

impl<'d, Ranges: Copy + 'd> Body<'d, Ranges> for segments::raw::Data<'d, (), Ranges> {
    type Bound = resident::bound::Unbounded;
    type Prepared = Self;

    fn len(&self) -> usize {
        segments::raw::Data::len(self).get()
    }
    fn is_empty(&self) -> bool {
        false
    }
    fn as_slice(&self) -> Option<&[u8]> {
        self.contiguous()
    }

    fn segments(&self) -> impl Iterator<Item: AsRef<[u8]>> + FusedIterator {
        self.into_iter()
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        Ok(self)
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        D::retained::<false>(place, body)
    }
}

impl<'d, 'input, 'bytes, Ranges: Copy + 'd> Body<'d, Ranges> for &'input mut &'bytes [u8] {
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<storage::NonEmpty<storage::Shared>>;

    const INLINE: bool = true;

    fn len(&self) -> usize {
        (**self).len()
    }

    fn as_slice(&self) -> Option<&[u8]> {
        Some(**self)
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        let bytes = match storage::NonEmpty::try_new(*self) {
            Ok(bytes) => bytes,
            Err(_) => return Ok(None),
        };
        storage::NonEmpty::<storage::Shared>::try_from(bytes)
            .map(Some)
            .map_err(storage::BuildError::from)
            .map_err(owned::Error::Build)
    }

    fn try_prepare_into<L: std::borrow::BorrowMut<usize>>(
        self,
        out: &mut write::raw::Slice<'_, L>,
    ) -> Result<ControlFlow<usize, Self::Prepared>, owned::Error> {
        let bytes = *self;
        if out.write_slice(bytes).is_ok() {
            return Ok(ControlFlow::Break(bytes.len()));
        }
        <Self as Body<'d, Ranges>>::try_prepare(self).map(ControlFlow::Continue)
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        current: Option<Id<'d>>,
    ) -> D::Stored {
        <&[u8] as Body<'d, Ranges>>::store::<DEFERRED_FIXED, S, D>(body, place, current)
    }
}

impl<'d, 'input, 'ranges, 'bytes, Ranges: Copy + 'd, N: o3::buffer::raw::Length> Body<'d, Ranges>
    for &'input mut o3::buffer::hold::raw::Set<'ranges, &'bytes [u8], N>
{
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<storage::NonEmpty<storage::Shared>>;

    const INLINE: bool = true;

    fn len(&self) -> usize {
        o3::buffer::hold::raw::Set::len(&**self)
    }

    fn as_slice(&self) -> Option<&[u8]> {
        self.contiguous()
    }

    fn segments(&self) -> impl Iterator<Item: AsRef<[u8]>> + FusedIterator {
        o3::buffer::hold::raw::Set::iter(&**self)
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        o3::buffer::hold::raw::Set::try_copy(self)
            .map_err(storage::BuildError::from)
            .map_err(owned::Error::Build)
    }

    fn try_prepare_into<L: std::borrow::BorrowMut<usize>>(
        self,
        out: &mut write::raw::Slice<'_, L>,
    ) -> Result<ControlFlow<usize, Self::Prepared>, owned::Error> {
        if let Some(bytes) = self.contiguous()
            && out.write_slice(bytes).is_ok()
        {
            return Ok(ControlFlow::Break(bytes.len()));
        }
        <Self as Body<'d, Ranges>>::try_prepare(self).map(ControlFlow::Continue)
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        current: Option<Id<'d>>,
    ) -> D::Stored {
        <&[u8] as Body<'d, Ranges>>::store::<DEFERRED_FIXED, S, D>(body, place, current)
    }
}

impl<'input, 'd, Inline: Copy, Ranges: Copy + 'd> Body<'d, Ranges>
    for &'input mut Option<segments::raw::Data<'d, Inline, Ranges>>
{
    type Bound = resident::bound::Unbounded;
    type Prepared = Self;

    const INLINE: bool = true;
    const BORROWS_OWNER: bool = true;

    fn len(&self) -> usize {
        self.as_ref().map_or(0, |body| body.len().get())
    }
    fn is_empty(&self) -> bool {
        self.is_none()
    }
    fn as_slice(&self) -> Option<&[u8]> {
        match self {
            Some(body) => body.contiguous(),
            None => Some(&[]),
        }
    }

    fn segments(&self) -> impl Iterator<Item: AsRef<[u8]>> + FusedIterator {
        self.iter().flat_map(IntoIterator::into_iter)
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        Ok(self)
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        match body.take() {
            Some(source) => D::retained::<true>(place, source.into_inline()),
            None => D::empty(place),
        }
    }
}

impl<'input, 'd, Ranges: Copy + 'd> Body<'d, Ranges>
    for o3::buffer::segments::raw::View<'input, 'd, Ranges>
{
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<o3::buffer::segments::raw::Part<'d, Ranges>>;

    const INLINE: bool = true;

    fn len(&self) -> usize {
        o3::buffer::segments::raw::View::len(self)
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self.as_ref())
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        self.try_project().map_err(owned::Error::Retain)
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        match body {
            Some(part) => D::retained::<true>(place, segments::raw::Data::from(part)),
            None => D::empty(place),
        }
    }
}

impl<'input, 'd, Ranges: Copy + 'd> Body<'d, Ranges> for &'input mut storage::Shared<resident::State<'d>> {
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<storage::NonEmpty<Self>>;

    const INLINE: bool = true;
    const BORROWS_OWNER: bool = true;

    fn len(&self) -> usize {
        storage::Shared::<resident::State<'_>>::as_ref(&**self).len()
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(storage::Shared::<resident::State<'_>>::as_ref(&**self))
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        Ok(storage::NonEmpty::try_new(self).ok())
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        match body {
            Some(source) => D::retained::<true>(
                place,
                segments::raw::Data::from(storage::NonEmpty::<storage::Shared<resident::State<'d>>>::from(source)),
            ),
            None => D::empty(place),
        }
    }
}

impl<'input, 'd, Ranges: Copy + 'd> Body<'d, Ranges>
    for o3::buffer::raw::Input<&'input mut storage::Shared<resident::State<'d>>, core::ops::Range<usize>>
{
    type Bound = resident::bound::Unbounded;
    type Prepared = Option<storage::NonEmpty<storage::Shared<resident::State<'d>>>>;

    const INLINE: bool = true;

    fn len(&self) -> usize {
        let bounds = self.as_parts().1;
        bounds.end - bounds.start
    }
    fn as_slice(&self) -> Option<&[u8]> {
        Some(self.as_ref())
    }

    fn try_prepare(self) -> Result<Self::Prepared, owned::Error> {
        self.try_project().map_err(owned::Error::Retain)
    }

    fn store<'place, const DEFERRED_FIXED: bool, S, D: Destination<'place, 'd, S, Ranges>>(
        body: Self::Prepared,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        match body {
            Some(body) => D::retained::<true>(place, segments::raw::Data::from(body)),
            None => D::empty(place),
        }
    }
}
