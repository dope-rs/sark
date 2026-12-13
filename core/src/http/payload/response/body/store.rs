use o3::buffer::{resident, segments, storage};

use crate::{
    http::payload::response::{Destination, body::sources::Sealed},
    request::Id,
};

pub trait Store<'d, Ranges: Copy + 'd, Source>: Sized {
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        current: Option<Id<'d>>,
    ) -> D::Stored;
}

impl<'d, Ranges: Copy + 'd, Source> Store<'d, Ranges, Source> for [u8; 0] {
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        D::empty(place)
    }
}

impl<'d, Ranges: Copy + 'd, Source> Store<'d, Ranges, Source> for storage::NonEmpty<Vec<u8>> {
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        D::owned(place, self)
    }
}

impl<'d, Ranges: Copy + 'd, Source> Store<'d, Ranges, Source>
    for storage::NonEmpty<storage::Owned>
{
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        D::allocated(place, self)
    }
}

impl<'d, Ranges: Copy + 'd, Source: Sealed> Store<'d, Ranges, Source>
    for storage::NonEmpty<storage::Shared>
{
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        if Source::SHARED_OWNER {
            D::shared::<false>(place, self)
        } else {
            D::shared::<true>(place, self)
        }
    }
}

impl<'d, Ranges: Copy + 'd, Source: Sealed> Store<'d, Ranges, Source>
    for storage::NonEmpty<storage::Shared<resident::State<'d>>>
{
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        let body = segments::raw::Data::from(self);
        if Source::SHARED_OWNER {
            D::retained::<false>(place, body)
        } else {
            D::retained::<true>(place, body)
        }
    }
}

impl<'d, Ranges: Copy + 'd, Source> Store<'d, Ranges, Source>
    for storage::NonEmpty<&mut storage::Shared<resident::State<'d>>>
{
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        let owner = storage::NonEmpty::<storage::Shared<resident::State<'d>>>::from(self);
        D::retained::<true>(place, segments::raw::Data::from(owner))
    }
}

impl<'d, Ranges: Copy + 'd, Source> Store<'d, Ranges, Source>
    for segments::raw::Data<'d, (), Ranges>
{
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        D::retained::<false>(place, self)
    }
}

impl<'d, Ranges: Copy + 'd, Inline: Copy, Source> Store<'d, Ranges, Source>
    for &mut Option<segments::raw::Data<'d, Inline, Ranges>>
{
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        match self.take() {
            Some(owner) => D::retained::<true>(place, owner.into_inline()),
            None => D::empty(place),
        }
    }
}

impl<'d, Ranges: Copy + 'd, Source> Store<'d, Ranges, Source> for segments::raw::Part<'d, Ranges> {
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        D::retained::<true>(place, self.into())
    }
}

impl<'bytes: 'd, 'd, Ranges: Copy + 'd, Source> Store<'d, Ranges, Source>
    for storage::NonEmpty<&'bytes [u8]>
{
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        _: Option<Id<'d>>,
    ) -> D::Stored {
        D::fixed::<DEFERRED>(place, self)
    }
}

impl<'d, Ranges: Copy + 'd, Source> Store<'d, Ranges, Source>
    for (
        Id<'d>,
        storage::NonEmpty<storage::Shared<resident::State<'d>>>,
    )
{
    fn place<'p, const DEFERRED: bool, S, D: Destination<'p, 'd, S, Ranges>>(
        self,
        place: D::Place,
        current: Option<Id<'d>>,
    ) -> D::Stored {
        let (id, owner) = self;
        let body = segments::raw::Data::from(owner);
        if current == Some(id) {
            D::retained::<true>(place, body)
        } else {
            D::retained::<false>(place, body)
        }
    }
}
