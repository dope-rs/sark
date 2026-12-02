use std::{marker::PhantomData, num};

use dope::core::driver::route::Identity;
use net::pools::entries::Bound;
use o3::{
    base::cell::region,
    depot::{
        self,
        capacity::Physical,
        queue::{
            indexed::lanes::{entry, runtime},
            links, tagged,
        },
    },
};

use crate::{dynamic::origin, exchange::net};

pub(crate) struct Tagged<'d, ID: Identity> {
    queue: region::Value<
        region::Identity<'d>,
        runtime::Fifo<(), num::NonZero<u32>, num::NonZero<u32>>,
    >,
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
            queue: token.bind(runtime::Fifo::try_from(capacity, tags)?),
            route: PhantomData,
        })
    }
}

impl<'d, ID: Identity> net::ReadyQueue<'d, ID, origin::Index<ID>> for Tagged<'d, ID> {
    /// The bound directory entry owns its generation and fixed origin tag.
    /// This queue stores only membership, removed before the slot is reusable.
    fn push_back<S>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        bound: &Bound<'_, 'd, ID, origin::Index<ID>, S>,
    ) -> Result<(), entry::Error<num::NonZero<u32>>> {
        let queue = token.borrow_mut(&self.queue);
        // SAFETY: the same Port constructs this queue and registry with one origin extent.
        let source =
            unsafe { depot::raw::Proof::<_, Physical>::new((&*queue, bound.tag().get())) };
        let endpoint = runtime::Fifo::endpoint_of(source);
        let index = bound.connection().index().into_usize();
        let Some(node) = queue.nodes().get(index) else {
            return Err(entry::Error {
                index,
                capacity: queue.capacity(),
            });
        };
        // SAFETY: this node is within the same admitted u32 allocation.
        let index = unsafe { <links::Index as depot::raw::Word>::from_offset(index) };
        if !node.hook.is_linked(index) {
            // SAFETY: the token lends this root, admitted endpoint and detached node.
            unsafe { node.hook.push::<false, _>(queue, endpoint, index) };
        }
        Ok(())
    }

    fn remove<S>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        bound: &Bound<'_, 'd, ID, origin::Index<ID>, S>,
    ) {
        let queue = token.borrow_mut(&self.queue);
        let index = bound.connection().index().into_usize();
        let Some(node) = queue.nodes().get(index) else {
            return;
        };
        // SAFETY: this node is within the same admitted u32 allocation.
        let index = unsafe { <links::Index as depot::raw::Word>::from_offset(index) };
        if node.hook.is_linked(index) {
            // SAFETY: the token retains the original linked node and all its neighbors.
            unsafe { node.hook.unlink(queue, index) };
        }
    }

    fn pop_front(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        tag: origin::Index<ID>,
    ) -> Option<usize> {
        let queue = token.borrow_mut(&self.queue);
        // SAFETY: the same Port constructs this queue and registry with one origin extent.
        let endpoint = runtime::Fifo::endpoint_of(unsafe {
            depot::raw::Proof::<_, Physical>::new((&*queue, tag.get()))
        });
        // SAFETY: this unchanged root retains the same admitted lane.
        let head = runtime::Fifo::head_from(unsafe {
            depot::raw::Proof::<_, Physical>::new((&*queue, tag.get()))
        });
        // SAFETY: the token exclusively lends this root and its admitted original head.
        unsafe { tagged::raw::Head::pop_front(head, queue, endpoint) }.map(|index| index.get())
    }

    fn front(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        tag: origin::Index<ID>,
    ) -> Option<usize> {
        let queue = token.borrow_mut(&self.queue);
        // SAFETY: the same Port constructs this queue and registry with one origin extent.
        let source = unsafe { depot::raw::Proof::<_, Physical>::new((&*queue, tag.get())) };
        runtime::Fifo::head_from(source).first().map(|index| index.get())
    }
}
