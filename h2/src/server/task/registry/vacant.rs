use std::{mem, num::NonZero};

use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::depot::{
    map::direct,
    queue::{indexed::slab, links},
};
use slab::phase;
use task::{
    Target,
    registry::{Record, Tag},
};

use crate::{server::task, stream};

type Slot<'a, 'd, ID, T, C = NonZero<u32>, P = phase::Vacant> =
    slab::Vacant<'a, Record<'d, ID, T>, Tag, { u32::MAX }, links::Hook, 0, C, P>;

/// Infallible commit capability after both task indices have been validated.
#[must_use = "a vacant H2 task admission is rolled back unless inserted"]
pub(in crate::server::task) struct Vacant<
    'a,
    'd,
    ID: Identity,
    T,
    P: phase::State = phase::Vacant,
> {
    task: Slot<'a, 'd, ID, T, NonZero<u32>, P>,
    index: direct::Vacant<'a, stream::Key, slab::Handle<Tag>>,
    connection: conn::Id<'d, ID>,
}

impl<'a, 'd, ID: Identity + 'd, T> Vacant<'a, 'd, ID, T> {
    pub(in crate::server::task) fn new(
        task: Slot<'a, 'd, ID, T>,
        index: direct::Vacant<'a, stream::Key, slab::Handle<Tag>>,
        id: conn::Id<'d, ID>,
    ) -> Self {
        const {
            assert!(
                mem::size_of::<Slot<'a, 'd, ID, T>>()
                    == mem::size_of::<Slot<'a, 'd, ID, T, o3::depot::capacity::Count>>()
            );
        }
        Self {
            task,
            index,
            connection: id,
        }
    }

    pub(in crate::server::task) fn target(
        self,
    ) -> (Target<'d, ID>, Vacant<'a, 'd, ID, T, phase::Issued>) {
        let Self { task, index, connection } = self;
        let (key, task) = task.key();
        (Target::new(key), Vacant { task, index, connection })
    }
}

impl<'a, 'd, ID: Identity + 'd, T> Vacant<'a, 'd, ID, T, phase::Issued> {
    pub(in crate::server::task) fn insert(self, value: T) {
        let Self { task, index, connection } = self;
        let occupied = task.insert(Record {
            connection,
            stream: index.key(),
            task: value,
            unreported: true,
        });
        index.insert(occupied.key());
    }
}
