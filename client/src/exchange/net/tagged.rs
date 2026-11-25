use std::{marker::PhantomData, num};

use dope::core::driver::route::Identity;
use net::pools::entries::Bound;
use o3::{
    base::cell::region,
    depot::{self, capacity::Physical, queue::{
        indexed::lanes::{entry, runtime::shared},
        tagged,
    }},
};

use crate::{dynamic::origin, exchange::net};

type Head<'q, 'd> = shared::Head<'q, 'd, (), num::NonZero<u32>, num::NonZero<u32>>;

pub(crate) struct Tagged<'d, ID: Identity> {
    queue: shared::Fifo<'d, (), num::NonZero<u32>, num::NonZero<u32>>,
    route: PhantomData<fn(ID) -> ID>,
}

impl<'d, ID: Identity> Tagged<'d, ID> {
    pub(crate) fn try_new(
        plan: net::Plan,
        tags: num::NonZero<u32>,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, tagged::Error<num::NonZero<u32>, num::NonZero<u32>>> {
        let capacity = plan.pool.capacity();
        Ok(Self {
            queue: shared::Fifo::try_from(capacity, tags, token)?,
            route: PhantomData,
        })
    }

    fn lane(&self, index: origin::Index<ID>) -> Head<'_, 'd> {
        // SAFETY: the same Port constructs this queue and registry with one origin extent.
        shared::Head::from_source(unsafe {
            depot::raw::Proof::<_, Physical>::new((&self.queue, index.get()))
        })
    }

}

impl<'d, ID: Identity> net::ReadyQueue<'d, ID, origin::Index<ID>>
    for Tagged<'d, ID>
{
    /// The bound directory entry owns its generation and fixed origin tag.
    /// This queue stores only membership, removed before the slot is reusable.
    fn push_back<S>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        bound: &Bound<'_, 'd, ID, origin::Index<ID>, S>,
    ) -> Result<(), entry::Error<num::NonZero<u32>>> {
        let head = self.lane(bound.tag());
        let mut lane = head.borrow(token);
        if let Some(vacant) = lane.entry(bound.connection().index().into_usize())? {
            vacant.insert::<false>(());
        }
        Ok(())
    }

    fn remove<S>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        bound: &Bound<'_, 'd, ID, origin::Index<ID>, S>,
    ) {
        self.lane(bound.tag()).take(token, bound.connection().index().into_usize(), ());
    }

    fn pop_front(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        tag: origin::Index<ID>,
    ) -> Option<usize> {
        self.lane(tag)
            .borrow(token)
            .pop_entry()
            .map(|(index, ())| index)
    }

    fn front(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        tag: origin::Index<ID>,
    ) -> Option<usize> {
        self.lane(tag)
            .borrow(token)
            .front()
            .map(|entry| entry.key().get())
    }
}
