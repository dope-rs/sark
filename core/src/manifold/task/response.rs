use crate::life;
use dope_core::executor::task::storage::fixed::{Id, direct};
use o3::{depot::arena::slab, mem::slot};
use std::convert::Infallible;

/// The actual destination of a fixed or streaming response.
pub trait StreamSlot<S> {
    type Owner;

    fn insert(self, source: Option<S>) -> Self::Owner;
}

impl<S> StreamSlot<S> for () {
    type Owner = Option<(Infallible, Infallible)>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        drop(source);
        None
    }
}

impl<'a, S> StreamSlot<S> for slot::Vacant<'a, S> {
    type Owner = Option<slot::Occupied<'a, S>>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        source.map(|source| self.insert(source))
    }
}

impl<'a, Tag, S, Held> StreamSlot<S> for (slot::Vacant<'a, super::Body<Tag, S, Held>>, Tag, Held) {
    type Owner = Option<slot::Occupied<'a, super::Body<Tag, S, Held>>>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let (place, tag, held) = self;
        source.map(|stream| place.insert(super::Body { tag, held, stream }))
    }
}

impl<'a, 's, 'd, F, D, A: slab::Storage, Tag, S, const COUNT: usize> StreamSlot<S>
    for (
        direct::raw::Admit<'a, 's, 'd, F, D, A>,
        Tag,
        super::Available<'_, COUNT>,
    )
where
    F: From<super::Body<Tag, S, ()>>,
{
    type Owner = Option<(
        Id<'s, 'd, D>,
        slab::raw::Anchored<'a, F, D, { u32::MAX }, false, 1, A>,
    )>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let (place, tag, quota) = self;
        source.map(|stream| {
            let member = place.insert(F::from(super::Body {
                tag,
                held: (),
                stream,
            }));
            quota.charge();
            member
        })
    }
}

impl<F, S> StreamSlot<S> for (slot::Vacant<'_, F>, ()) {
    type Owner = Option<(Infallible, Infallible)>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        drop(source);
        None
    }
}

impl<F, Tag, S> StreamSlot<S> for (slot::Vacant<'_, F>, (Tag,))
where
    F: From<super::Body<Tag, S, ()>>,
{
    type Owner = Option<((), ())>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let (mut place, (tag,)) = self;
        source.map(|stream| {
            place.get_mut().write(F::from(super::Body {
                tag,
                held: (),
                stream,
            }));
            ((), ())
        })
    }
}

pub enum State {
    Complete(life::Outcome),
    Streaming,
}
