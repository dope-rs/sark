use std::{marker::PhantomData, num::NonZero};

use dope::core::driver::{
    route::Identity,
    schedule::ready::wake::{
        self,
        queue::{Error, Queue, Registration},
    },
};
use o3::{
    alloc::{self, array},
    base::cell::region,
    depot::{self, queue},
};
use queue::{
    indexed::lanes::{self, entry},
    links,
    resident::Fixed,
    tagged,
};

use crate::exchange::net::pools::entries::Bound;

pub(crate) trait PoolTag<'d, ID: Identity>: Copy {
    type Ready: ReadyQueue<'d, ID, Self>;
    type Lanes;
    type Connections: AsRef<[Queue<'d, Fixed<1>>]>;

    fn wake(self, queue: &Queue<'d, Self::Lanes>);

    fn register<'target>(
        self,
        queue: &'target Queue<'d, Self::Lanes>,
        entry: &mut Registration<'target, 'd, Self::Lanes>,
        wake: &wake::Waker<'d>,
    ) -> Result<(), Error>;
}

pub(crate) trait ReadyQueue<'d, ID: Identity, Tag: Copy> {
    fn push_back<S>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        bound: &Bound<'_, 'd, ID, Tag, S>,
    ) -> Result<(), entry::Error<NonZero<u32>>>;
    fn remove<S>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        bound: &Bound<'_, 'd, ID, Tag, S>,
    );
    fn pop_front(&self, token: &mut region::Token<region::Identity<'d>>, tag: Tag)
    -> Option<usize>;
    fn front(&self, token: &mut region::Token<region::Identity<'d>>, tag: Tag) -> Option<usize>;
}

pub(crate) struct FixedReady<'d, ID: Identity> {
    queue: region::Value<
        region::Identity<'d>,
        array::raw::Block<
            lanes::Value<()>,
            tagged::Domain<[links::raw::Chain; 1], NonZero<u32>>,
            [links::raw::Chain; 1],
        >,
    >,
    route: PhantomData<fn(ID) -> ID>,
}

impl<'d, ID: Identity> FixedReady<'d, ID> {
    pub(crate) fn try_new(
        capacity: NonZero<u32>,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            queue: token.bind(
                tagged::Domain::<[links::raw::Chain; 1], _>::new(capacity).allocate::<()>()?,
            ),
            route: PhantomData,
        })
    }

    pub(crate) fn has_ready(&self, token: &region::Token<region::Identity<'d>>) -> bool {
        let [head] = depot::raw::TagStore::heads(token.borrow(&self.queue));
        head.first().is_some()
    }
}

impl<'d, ID: Identity> ReadyQueue<'d, ID, ()> for FixedReady<'d, ID> {
    /// The directory owns the generation; this queue retains only membership.
    /// Retirement removes membership before that directory slot can be reused.
    fn push_back<S>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        bound: &Bound<'_, 'd, ID, (), S>,
    ) -> Result<(), entry::Error<NonZero<u32>>> {
        let queue = token.borrow_mut(&self.queue);
        let index = bound.connection().index().into_usize();
        let Some(node) = queue.get(index) else {
            return Err(entry::Error {
                index,
                capacity: queue.extent().capacity(),
            });
        };
        // SAFETY: this node is within the same admitted u32 allocation.
        let index = unsafe { <links::Index as depot::raw::Word>::from_offset(index) };
        if !node.hook.is_linked(index) {
            // SAFETY: the token exclusively lends this root and its detached node.
            unsafe {
                node.hook.push::<false, _>(queue, NonZero::<u32>::MAX, index)
            };
        }
        Ok(())
    }

    fn remove<S>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        bound: &Bound<'_, 'd, ID, (), S>,
    ) {
        let queue = token.borrow_mut(&self.queue);
        let index = bound.connection().index().into_usize();
        let Some(node) = queue.get(index) else {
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
        (): (),
    ) -> Option<usize> {
        let queue = token.borrow_mut(&self.queue);
        let [head] = depot::raw::TagStore::heads(queue);
        // SAFETY: the token exclusively lends this root and its original single head.
        unsafe { tagged::raw::Head::pop_front(head, queue, NonZero::<u32>::MAX) }
            .map(|index| index.get())
    }

    fn front(&self, token: &mut region::Token<region::Identity<'d>>, (): ()) -> Option<usize> {
        let [head] = depot::raw::TagStore::heads(token.borrow(&self.queue));
        head.first().map(|index| index.get())
    }
}

impl<'d, ID: Identity> PoolTag<'d, ID> for () {
    type Ready = FixedReady<'d, ID>;
    type Lanes = Fixed<1>;
    type Connections = [Queue<'d, Fixed<1>>; 1];

    fn wake(self, queue: &Queue<'d, Self::Lanes>) {
        queue.wake_one::<0>();
    }

    fn register<'target>(
        self,
        queue: &'target Queue<'d, Self::Lanes>,
        entry: &mut Registration<'target, 'd, Self::Lanes>,
        wake: &wake::Waker<'d>,
    ) -> Result<(), Error> {
        queue.try_register::<0>(entry, wake).map_err(Into::into)
    }
}
