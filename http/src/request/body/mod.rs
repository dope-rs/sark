use std::{convert::Infallible, iter::FusedIterator, ops::ControlFlow};

use o3::buffer::{
    bytes::scope,
    hold::ranges,
    resident, segments::{self, Shape}, storage,
    write::{Sink as _, SpareExt as _},
};

use o3::mem::Rejected;

use crate::{
    owner::{handoff, handoff::stage},
    payload::{
        owned,
        response,
    },
};

mod error;
pub mod iter;
mod retained;
mod view;

pub use error::Error;
#[doc(hidden)]
pub use retained::Retained;
pub use view::View;

pub trait Source<'d>: Sized {
    type Borrowed: Source<'d>;
    type Owned: Source<'d>;
    type Slice;
    type Contiguous;

    fn body(&self) -> Ref<'_, 'd>;
    fn into_segments(self) -> ControlFlow<Self::Owned, Self::Borrowed>;
    fn try_contiguous(self)
        -> Result<ControlFlow<Self::Contiguous, Self::Slice>, Rejected<Self, Error>>;

    fn slice(value: &Self::Slice) -> View<'_, 'd>;
    fn contiguous(value: &Self::Contiguous) -> View<'_, 'd>;
    fn into_owned(value: Self::Owned) -> Shape<resident::Shared<'d>>;
    fn into_contiguous(value: Self::Contiguous) -> resident::Shared<'d>;
}
impl<'d> Source<'d> for Infallible {
    type Borrowed = Self;
    type Owned = Self;
    type Slice = Self;
    type Contiguous = Self;

    fn body(&self) -> Ref<'_, 'd> { match *self {} }
    fn into_segments(self) -> ControlFlow<Self, Self> { match self {} }

    fn try_contiguous(self) -> Result<ControlFlow<Self, Self>, Rejected<Self, Error>> {
        match self {}
    }

    fn slice(value: &Self) -> View<'_, 'd> { match *value {} }
    fn contiguous(value: &Self) -> View<'_, 'd> { match *value {} }
    fn into_owned(value: Self) -> Shape<resident::Shared<'d>> { match value {} }
    fn into_contiguous(value: Self) -> resident::Shared<'d> { match value {} }
}
impl<'d> Source<'d> for () {
    type Borrowed = Self;
    type Owned = Infallible;
    type Slice = Infallible;
    type Contiguous = Infallible;

    fn body(&self) -> Ref<'_, 'd> { Ref::discarded(0) }
    fn into_segments(self) -> ControlFlow<Infallible, Self> { ControlFlow::Continue(()) }

    fn try_contiguous(self)
        -> Result<ControlFlow<Infallible, Infallible>, Rejected<Self, Error>>
    {
        Err(Rejected::new(self, Error::Borrowed {
            len: 0, count: segments::Count::EMPTY,
        }))
    }

    fn slice(value: &Infallible) -> View<'_, 'd> { match *value {} }
    fn contiguous(value: &Infallible) -> View<'_, 'd> { match *value {} }
    fn into_owned(value: Infallible) -> Shape<resident::Shared<'d>> { match value {} }
    fn into_contiguous(value: Infallible) -> resident::Shared<'d> { match value {} }
}
impl<'s, 'd> Source<'d> for &'s [u8] {
    type Borrowed = Self;
    type Owned = Infallible;
    type Slice = Self;
    type Contiguous = Infallible;

    fn body(&self) -> Ref<'_, 'd> { Ref::from_slice(self) }

    fn into_segments(self) -> ControlFlow<Infallible, Self> {
        ControlFlow::Continue(self)
    }

    fn try_contiguous(self)
        -> Result<ControlFlow<Infallible, Self>, Rejected<Self, Error>>
    {
        Ok(ControlFlow::Continue(self))
    }

    fn slice(value: &Self) -> View<'_, 'd> { View::Slice(value) }
    fn contiguous(value: &Infallible) -> View<'_, 'd> { match *value {} }
    fn into_owned(value: Infallible) -> Shape<resident::Shared<'d>> { match value {} }
    fn into_contiguous(value: Infallible) -> resident::Shared<'d> { match value {} }
}
impl<'s, 'r, 'd> Source<'d> for ranges::Set<'s, 'r, [u8]> {
    type Borrowed = Self;
    type Owned = Infallible;
    type Slice = &'s [u8];
    type Contiguous = resident::Shared<'d>;

    fn body(&self) -> Ref<'_, 'd> { Ref::from_ranges(self) }

    fn into_segments(self) -> ControlFlow<Infallible, Self> {
        ControlFlow::Continue(self)
    }

    fn try_contiguous(self)
        -> Result<ControlFlow<resident::Shared<'d>, &'s [u8]>, Rejected<Self, Error>>
    {
        if let Some(bytes) = ranges::Set::contiguous(&self) {
            return Ok(ControlFlow::Continue(bytes));
        }
        match Ref::from_ranges(&self).try_copy() {
            Ok(owner) => Ok(ControlFlow::Break(resident::Shared::from(owner))),
            Err(error) => Err(Rejected::new(self, Error::Owned(error))),
        }
    }

    fn slice(value: &Self::Slice) -> View<'_, 'd> { View::Slice(value) }

    fn contiguous(value: &Self::Contiguous) -> View<'_, 'd> {
        View::Resident(value)
    }

    fn into_owned(value: Infallible) -> Shape<resident::Shared<'d>> { match value {} }
    fn into_contiguous(value: resident::Shared<'d>) -> resident::Shared<'d> { value }
}
impl<'d> Source<'d> for Shape<resident::Shared<'d>> {
    type Borrowed = Infallible;
    type Owned = Self;
    type Slice = Infallible;
    type Contiguous = resident::Shared<'d>;

    fn body(&self) -> Ref<'_, 'd> { Ref::from(self) }
    fn into_segments(self) -> ControlFlow<Self, Infallible> { ControlFlow::Break(self) }

    fn try_contiguous(self)
        -> Result<ControlFlow<resident::Shared<'d>, Infallible>, Rejected<Self, Error>>
    {
        let owner = match self {
            Shape::Empty => resident::Shared::from(&[][..]),
            Shape::One(owner) => owner.into_storage(),
            Shape::Many(owner) => match owner.as_chain().try_flatten() {
                Ok(bytes) => {
                    drop(owner);
                    resident::Shared::from(bytes)
                }
                Err(error) => return Err(Rejected::new(
                    Shape::Many(owner),
                    Error::Owned(crate::payload::owned::Error::Storage(error)),
                )),
            },
        };
        Ok(ControlFlow::Break(owner))
    }

    fn slice(value: &Infallible) -> View<'_, 'd> { match *value {} }

    fn contiguous(value: &Self::Contiguous) -> View<'_, 'd> {
        View::Resident(value)
    }

    fn into_owned(value: Self) -> Self { value }
    fn into_contiguous(value: resident::Shared<'d>) -> resident::Shared<'d> { value }
}
impl<'s, 'd> Source<'d> for Ref<'s, 'd> {
    type Borrowed = Self;
    type Owned = Infallible;
    type Slice = View<'s, 'd>;
    type Contiguous = Infallible;

    fn body(&self) -> Ref<'_, 'd> { *self }
    fn into_segments(self) -> ControlFlow<Infallible, Self> { ControlFlow::Continue(self) }

    fn try_contiguous(self)
        -> Result<ControlFlow<Infallible, View<'s, 'd>>, Rejected<Self, Error>>
    {
        let view = match self.storage {
            RefStorage::Retained(owner) => owner.contiguous(),
            _ => self.as_slice().map(View::Slice),
        };
        match view {
            Some(view) => Ok(ControlFlow::Continue(view)),
            None => Err(Rejected::new(self, Error::Borrowed {
                len: self.len(), count: self.count(),
            })),
        }
    }

    fn slice(value: &Self::Slice) -> View<'_, 'd> { *value }
    fn contiguous(value: &Infallible) -> View<'_, 'd> { match *value {} }
    fn into_owned(value: Infallible) -> Shape<resident::Shared<'d>> { match value {} }
    fn into_contiguous(value: Infallible) -> resident::Shared<'d> { match value {} }
}
impl<'d> Source<'d> for resident::Shared<'d> {
    type Borrowed = Infallible;
    type Owned = Self;
    type Slice = Infallible;
    type Contiguous = Self;

    fn body(&self) -> Ref<'_, 'd> {
        let value = self;
        Ref::from(View::Resident(value))
    }

    fn into_segments(self) -> ControlFlow<Self, Infallible> { ControlFlow::Break(self) }

    fn try_contiguous(self)
        -> Result<ControlFlow<Self, Infallible>, Rejected<Self, Error>>
    {
        Ok(ControlFlow::Break(self))
    }

    fn slice(value: &Infallible) -> View<'_, 'd> { match *value {} }
    fn contiguous(value: &Self) -> View<'_, 'd> { View::Resident(value) }

    fn into_owned(value: Self) -> Shape<resident::Shared<'d>> {
        Shape::from(value)
    }

    fn into_contiguous(value: Self) -> resident::Shared<'d> { value }
}

impl<'d> Source<'d> for storage::Shared {
    type Borrowed = Infallible;
    type Owned = Self;
    type Slice = Infallible;
    type Contiguous = Self;

    fn body(&self) -> Ref<'_, 'd> {
        let value = self;
        Ref::from(View::Shared(value))
    }

    fn into_segments(self) -> ControlFlow<Self, Infallible> { ControlFlow::Break(self) }

    fn try_contiguous(self)
        -> Result<ControlFlow<Self, Infallible>, Rejected<Self, Error>>
    {
        Ok(ControlFlow::Break(self))
    }

    fn slice(value: &Infallible) -> View<'_, 'd> { match *value {} }
    fn contiguous(value: &Self) -> View<'_, 'd> { View::Shared(value) }

    fn into_owned(value: Self) -> Shape<resident::Shared<'d>> {
        Shape::from(resident::Shared::from(value))
    }

    fn into_contiguous(value: Self) -> resident::Shared<'d> { resident::Shared::from(value) }
}

#[derive(Clone, Copy, Debug)]
enum RefStorage<'req, 'd> {
    Discarded,
    Empty(&'req [u8]),
    /// One nonempty slice, admitted by `Ref::from_slice`.
    Slice(&'req [u8]),
    Retained(Retained<'req, 'd>),
    Ranges(&'req ranges::Set<'req, 'req, [u8]>),
}

/// Borrowed logical body preserving transport segmentation.
#[derive(Clone, Copy, Debug)]
pub struct Ref<'req, 'd> {
    storage: RefStorage<'req, 'd>,
    len: usize,
}

impl<'req, 'd> Ref<'req, 'd> {
    /// Classifies an empty view or one nonempty borrowed segment.
    pub const fn from_slice(bytes: &'req [u8]) -> Self {
        let storage = if bytes.is_empty() {
            RefStorage::Empty(bytes)
        } else {
            RefStorage::Slice(bytes)
        };
        Self {
            storage,
            len: bytes.len(),
        }
    }

    #[doc(hidden)]
    pub const fn discarded(len: usize) -> Self {
        Self {
            storage: RefStorage::Discarded,
            len,
        }
    }

    #[doc(hidden)]
    pub const fn from_ranges(ranges: &'req ranges::Set<'req, 'req, [u8]>) -> Self {
        Self {
            storage: RefStorage::Ranges(ranges),
            len: ranges.len(),
        }
    }

    pub const fn len(&self) -> usize {
        self.len
    }

    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn count(&self) -> segments::Count {
        match self.storage {
            RefStorage::Discarded | RefStorage::Empty(_) => segments::Count::EMPTY,
            RefStorage::Slice(_) => segments::Count::ONE,
            RefStorage::Retained(body) => body.count(),
            RefStorage::Ranges(ranges) => ranges.count(),
        }
    }

    pub fn segment(&self, index: usize) -> Option<&'req [u8]> {
        match self.storage {
            RefStorage::Discarded | RefStorage::Empty(_) => None,
            RefStorage::Slice(bytes) => (index == 0).then_some(bytes),
            RefStorage::Retained(body) => body.segment(index),
            RefStorage::Ranges(ranges) => ranges.get(index).map(|view| view.as_slice()),
        }
    }

    pub fn segments(self) -> iter::Slices<'req, 'd> {
        iter::Slices::new(self)
    }

    pub fn as_slice(&self) -> Option<&'req [u8]> {
        match self.storage {
            RefStorage::Discarded => None,
            RefStorage::Empty(bytes) => Some(bytes),
            RefStorage::Slice(bytes) => Some(bytes),
            RefStorage::Retained(body) => body.as_slice(),
            RefStorage::Ranges(ranges) => ranges.contiguous(),
        }
    }

    /// Copies the logical body into one exact shared owner.
    pub fn try_copy(self) -> Result<storage::Shared, owned::Error> {
        if let RefStorage::Discarded = self.storage {
            return Err(owned::Error::Discarded);
        }
        let mut owner = storage::Owned::try_with(self.len())
            .map_err(storage::BuildError::from)
            .map_err(owned::Error::Build)?;
        let mut out = owner.spare();
        for part in self.segments() {
            out.write_slice(part)
                .map_err(storage::BuildError::Build)
                .map_err(owned::Error::Build)?;
        }
        out.commit();
        Ok(owner.freeze())
    }

    pub(crate) const fn try_retained(self) -> Result<Retained<'req, 'd>, Self> {
        match self.storage {
            RefStorage::Retained(body) => Ok(body),
            _ => Err(self),
        }
    }
}

impl<'src, 'd> response::Body<'d> for Ref<'src, 'd> {
    type Bound = o3::buffer::resident::bound::Unbounded;
    type Selected<S, B> = handoff::Selection<'d, S, B>;

    const INLINE: bool = true;

    fn len(&self) -> usize {
        self.len
    }

    fn as_slice(&self) -> Option<&[u8]> {
        Self::as_slice(self)
    }

    fn segments(&self) -> impl ExactSizeIterator<Item = &[u8]> + FusedIterator {
        iter::Slices::new(*self)
    }

    fn try_resolve<'req, H: scope::Source, O: stage::Body<'req, 'd>>(
        self,
        slot: &handoff::Slot<'req, 'd, H, O>,
    ) -> Result<Self::Selected<H::Selection, O>, owned::Error> {
        handoff::Selection::try_view(slot, self)
    }

    fn try_resolve_into<
        'req,
        H: scope::Source,
        O: stage::Body<'req, 'd>,
        L: std::borrow::BorrowMut<usize>,
    >(
        self,
        slot: &handoff::Slot<'req, 'd, H, O>,
        out: &mut o3::buffer::write::Slice<'_, L>,
    ) -> Result<ControlFlow<usize, handoff::Selection<'d, H::Selection, O>>, owned::Error> {
        if matches!(self.storage, RefStorage::Slice(_) | RefStorage::Ranges(_))
            && let Some(bytes) = self.as_slice()
            && let Some(written) = handoff::copy::into(out, bytes)
        {
            return Ok(ControlFlow::Break(written));
        }
        self.try_resolve(slot).map(ControlFlow::Continue)
    }
}

const _: () = {
    assert!(core::mem::size_of::<Ref<'static, 'static>>() == 4 * core::mem::size_of::<usize>());
};

impl<'req, 'd> From<&'req o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>>
    for Ref<'req, 'd>
{
    fn from(body: &'req o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>) -> Self {
        Self {
            storage: RefStorage::Retained(Retained::Segments(body)),
            len: body.len(),
        }
    }
}
