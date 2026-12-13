use dope_core::driver::schedule::ready::node;
use dope_fiber::task::{
    Stream, context,
    storage::fixed::{
        Admit, Id,
        schedule::{
            entry::{self, Record, Vacant},
            queue,
        },
    },
};
use o3::{base::num, depot::arena::slab, mem::slot};
use sark_core::{
    manifold::{stream::Boundary, task::Body},
    route::Reject,
};
use sark_http::payload::response::dispatch::chunk::Chunk;
use std::{convert::Infallible, ops::ControlFlow, pin::Pin, task::Poll};

pub trait Denial {
    fn reject(self) -> Reject;
}

impl<T: Copy> Denial for queue::Error<T> {
    fn reject(self) -> Reject {
        match self {
            queue::Error::Task(node::Error::Capacity { .. }) | queue::Error::IdentityExhausted => {
                Reject::Unavailable
            }
            queue::Error::Task(node::Error::ParentStale | node::Error::WakeHopCeiling { .. })
            | queue::Error::Owner(
                queue::OwnerError::Foreign { .. } | queue::OwnerError::Stale { .. },
            ) => Reject::Internal,
        }
    }
}

#[must_use]
pub enum Chunked<'d, E> {
    Held,
    Pending,
    Done,
    Item(Result<(Chunk<'d>, Boundary), E>),
}

impl<'d, E> Chunked<'d, E> {
    pub fn poll<S, W: num::raw::Word>(
        mut arm: slot::Arm<'_, slot::Leaf<context::Child<S, bool>>, W>,
        admit: context::Admission<'_, '_, 'd>,
    ) -> Self
    where
        S: Stream<'d>,
        S::Item: TryInto<Chunk<'d>, Error = E>,
    {
        if arm.value().metadata {
            return Self::Held;
        }
        let (item, mut arm) = match admit.advance(arm) {
            Poll::Pending => return Self::Pending,
            Poll::Ready(ControlFlow::Break(_)) => return Self::Done,
            Poll::Ready(ControlFlow::Continue(next)) => next,
        };
        let chunk = match item.try_into() {
            Ok(chunk) => chunk,
            Err(error) => return Self::Item(Err(error)),
        };
        let mut body = arm.value();
        *body.as_mut().metadata_mut() = true;
        let boundary = if body.child.is_final() {
            Boundary::End
        } else {
            Boundary::More
        };
        Self::Item(Ok((chunk, boundary)))
    }
}

/// The initialized queued fields and their route counters have one owner.
pub trait Storage<'d>: Sized {
    type Quotas;
    fn clear_held(self: Pin<&mut Self>) -> ControlFlow<()>;

    fn cancel<'slot, Target: Copy, Source: 'slot>(
        entry: Record<'slot, 'd, Self, Target, Source>,
        quotas: &mut Self::Quotas,
    ) -> Target;
}

#[must_use]
pub struct Available<'a, const COUNT: usize>([&'a mut u32; COUNT]);

impl<'a, const COUNT: usize> Available<'a, COUNT> {
    pub fn charge(mut self) -> Quota<'a, COUNT> {
        let () = <Quota<'a, COUNT>>::VALID;
        for left in &mut self.0 {
            **left -= 1;
        }
        Quota(self.0)
    }
}

#[repr(transparent)]
pub struct Quota<'a, const COUNT: usize>([&'a mut u32; COUNT]);

impl<'a, const COUNT: usize> Quota<'a, COUNT> {
    const VALID: () = assert!(COUNT <= 1);

    pub const fn new(counters: [&'a mut u32; COUNT]) -> Self {
        let () = Self::VALID;
        Self(counters)
    }

    pub fn available(counters: [&'a mut u32; COUNT]) -> Option<Available<'a, COUNT>> {
        let () = Self::VALID;
        for left in &counters {
            if **left == 0 {
                return None;
            }
        }
        Some(Available(counters))
    }

    /// Discard the selected pinned product before returning its exact route quota.
    pub fn discard<'slot, 'd, F, Target: Copy, S: 'slot, const DETACHED: bool>(
        self,
        entry: Record<'slot, 'd, F, Target, S, DETACHED>,
    ) -> Target {
        let target = entry.discard();
        self.refund();
        target
    }

    pub fn release<'slot, 'd, F, Target: Copy, S: 'slot, const DETACHED: bool>(
        self,
        entry: Vacant<'slot, 'd, F, Target, S, DETACHED>,
    ) {
        drop(entry);
        self.refund();
    }

    pub fn refund(self) {
        for left in self.0 {
            *left += 1;
        }
    }
}

impl<'d> Storage<'d> for Infallible {
    type Quotas = ();
    fn clear_held(self: Pin<&mut Self>) -> ControlFlow<()> {
        match *self.as_ref().get_ref() {}
    }

    fn cancel<'slot, Target: Copy, Source: 'slot>(
        mut entry: Record<'slot, 'd, Self, Target, Source>,
        _: &mut (),
    ) -> Target {
        match *entry.value().as_ref().get_ref() {}
    }
}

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

impl<'a, 'd, F, T: Copy, Q: 'a, Tag, S, const DETACHED: bool> StreamSlot<S>
    for (entry::Vacant<'a, 'd, F, T, Q, DETACHED>, Tag)
where
    Tag: entry::Variant<F, Value = Body<Tag, S>>,
{
    type Owner = Option<entry::Record<'a, 'd, F, T, Q, DETACHED>>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let (place, tag) = self;
        let stream = source?;
        Some(place.insert::<Tag>(Body {
            tag,
            held: true,
            stream,
        }))
    }
}

impl<'a, 's, 'd, F, D, A: slab::Storage, Tag, S, const COUNT: usize> StreamSlot<S>
    for (Admit<'a, 's, 'd, F, D, A>, Tag, Available<'_, COUNT>)
where
    F: From<Body<Tag, S, ()>>,
{
    type Owner = Option<(
        Id<'s, 'd, D>,
        slab::raw::Anchored<'a, F, D, { u32::MAX }, false, 1, A>,
    )>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let (place, tag, quota) = self;
        let stream = source?;
        let member = place.insert(F::from(Body {
            tag,
            held: (),
            stream,
        }));
        quota.charge();
        Some(member)
    }
}

impl<F, S> StreamSlot<S> for (Pin<&mut F>, ()) {
    type Owner = Option<(Infallible, Infallible)>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        drop(source);
        None
    }
}

impl<F, Tag, S> StreamSlot<S> for (Pin<&mut F>, (Tag,))
where
    F: From<Body<Tag, S, ()>>,
{
    type Owner = Option<((), ())>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let (mut place, (tag,)) = self;
        let stream = source?;
        place.set(F::from(Body {
            tag,
            held: (),
            stream,
        }));
        Some(((), ()))
    }
}
