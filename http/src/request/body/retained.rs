use std::{borrow::Borrow, convert::Infallible, ptr};

use o3::buffer::{
    self, Residency as _, hold, resident, segments,
    storage::{self, backing},
};
use segments::Shape;

use crate::{
    owner::handoff::stage,
    payload::owned,
    request::body,
};

#[derive(Clone, Copy, Debug)]
pub enum Retained<'req, 'd> {
    Segments(&'req Shape<resident::Shared<'d>>),
    Resident(&'req resident::Shared<'d>),
    Shared(&'req storage::Shared),
}

impl<'req, 'd> Retained<'req, 'd> {
    pub(crate) fn count(self) -> segments::Count {
        match self {
            Self::Segments(owner) => owner.count(),
            Self::Resident(owner) => segments::Count::new(u32::from(!owner.is_empty())),
            Self::Shared(owner) => segments::Count::new(u32::from(!owner.is_empty())),
        }
    }

    pub(crate) fn segment(self, index: usize) -> Option<&'req [u8]> {
        match self {
            Self::Segments(owner) => match owner {
                Shape::Empty => None,
                Shape::One(owner) => (index == 0).then(|| owner.as_ref()),
                Shape::Many(owners) => owners.as_chain().segments().nth(index).map(AsRef::as_ref),
            },
            Self::Resident(owner) => (index == 0 && !owner.is_empty()).then(|| owner.as_slice()),
            Self::Shared(owner) => (index == 0 && !owner.is_empty()).then(|| owner.as_ref()),
        }
    }

    pub(crate) fn as_slice(&self) -> Option<&'req [u8]> {
        match *self {
            Self::Segments(owner) => owner.contiguous(),
            Self::Resident(owner) => Some(owner.as_slice()),
            Self::Shared(owner) => Some(owner.as_ref()),
        }
    }

    pub(crate) fn contiguous(self) -> Option<body::View<'req, 'd>> {
        match self {
            Self::Segments(owner) => match owner {
                Shape::Empty => Some(body::View::Slice(&[])),
                Shape::One(owner) => Some(body::View::Resident(owner.get_ref())),
                Shape::Many(_) => None,
            },
            Self::Resident(owner) => Some(body::View::Resident(owner)),
            Self::Shared(owner) => Some(body::View::Shared(owner)),
        }
    }

    pub(crate) fn is_same(self, other: Self) -> bool {
        match (self, other) {
            (Self::Segments(left), Self::Segments(right)) => ptr::eq(left, right),
            (Self::Resident(left), Self::Resident(right)) => ptr::eq(left, right),
            (Self::Shared(left), Self::Shared(right)) => ptr::eq(left, right),
            _ => false,
        }
    }

    pub fn charge(self) -> hold::Charge {
        match self {
            Self::Segments(owner) => match owner {
                Shape::Empty => hold::Charge::default(),
                Shape::One(owner) => hold::Charge::from_owner(owner.len().get(), owner.resident()),
                Shape::Many(owners) => hold::Charge::from(owners.as_chain()),
            },
            Self::Resident(owner) => owner
                .backing()
                .map_or_else(hold::Charge::default, |backing| {
                    hold::Charge::from_owner(owner.len(), backing.resident())
                }),
            Self::Shared(owner) => owner
                .backing()
                .map_or_else(hold::Charge::default, |backing| {
                    hold::Charge::from_owner(owner.len(), backing.resident())
                }),
        }
    }

    pub(crate) fn contains(self, response: backing::View<'_, '_>) -> bool {
        match self {
            Self::Segments(owner) => owner.owners().any(|owner| {
                owner.backing().is_some_and(|backing| backing.contains(&response))
            }),
            Self::Resident(owner) => owner
                .backing()
                .is_some_and(|backing| backing.contains(&response)),
            Self::Shared(owner) => owner
                .backing()
                .is_some_and(|backing| backing.contains(&response)),
        }
    }

    pub fn try_clone(self) -> Result<Shape<resident::Shared<'d>>, owned::Error> {
        match self {
            Self::Segments(owner) => Ok(match owner {
                Shape::Empty => Shape::Empty,
                Shape::One(owner) => Shape::One(owner.try_clone().map_err(owned::Error::Retain)?),
                Shape::Many(owners) => Shape::Many(
                    segments::Exact::try_new(owners)
                        .map_err(owned::Error::Metadata)?
                        .try_collect()
                        .map_err(owned::Error::Retain)?,
                ),
            }),
            Self::Resident(owner) => owner.try_clone().map(Shape::from).map_err(owned::Error::Retain),
            Self::Shared(owner) => owner.try_clone()
                .map(|owner| Shape::from(resident::Shared::from(owner)))
                .map_err(owned::Error::Retain),
        }
    }

    pub(crate) fn try_slice(
        self,
        bytes: &[u8],
    ) -> Result<Option<Shape<resident::Shared<'d>>>, owned::Error> {
        match self {
            Self::Segments(owner) => {
                let select =
                    |owner: &'req resident::Shared<'d>| buffer::View::new(owner).select(bytes);
                let view = match owner {
                    Shape::Empty => None,
                    Shape::One(owner) => select(owner.get_ref()),
                    Shape::Many(owners) => owners.as_chain().segments().find_map(select),
                };
                view.map(|view| {
                    view.try_retain().map(Shape::from).map_err(owned::Error::Retain)
                }).transpose()
            }
            Self::Resident(owner) => buffer::View::new(owner)
                .select(bytes)
                .map(|view| view.try_retain().map(Shape::from).map_err(owned::Error::Retain))
                .transpose(),
            Self::Shared(owner) => buffer::View::new(owner)
                .select(bytes)
                .map(|view| view.try_retain()
                    .map(|owner| Shape::from(resident::Shared::from(owner)))
                    .map_err(owned::Error::Retain))
                .transpose(),
        }
    }
}

const _: () = assert!(size_of::<Retained<'static, 'static>>() == 2 * size_of::<usize>());

impl<'req, 'd: 'req> stage::Body<'req, 'd> for Retained<'req, 'd> {
    type Deferred = ();

    fn defer(self) {}
}
impl<'req, 'd: 'req> Borrow<Retained<'req, 'd>> for Infallible {
    fn borrow(&self) -> &Retained<'req, 'd> {
        match *self {}
    }
}
