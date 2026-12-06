use dope::manifold::client::app::Stop;
use std::marker;

use crate::exchange::capacity;
use dope::core::driver::{
    route::Identity,
    schedule::{app, ready::wake},
};
use dope::core::executor::task::context::Context;
use o3::depot::queue::resident::{self, Fixed};
use wake::queue;

use crate::exchange::net;

pub(crate) struct Waiters<'d, ID: Identity, Tag: net::PoolTag<'d, ID>> {
    active: queue::Queue<'d, Tag::Lanes>,
    connection: Tag::Connections,
    tag: marker::PhantomData<fn(Tag) -> (Tag, ID)>,
}

impl<'d, ID: Identity, Tag: net::PoolTag<'d, ID>> Waiters<'d, ID, Tag> {
    pub(crate) fn new(active: queue::Queue<'d, Tag::Lanes>, conns: Tag::Connections) -> Self {
        Self {
            active,
            connection: conns,
            tag: marker::PhantomData,
        }
    }

    pub(crate) fn register<'target>(
        &'target self,
        tag: Tag,
        entry: &mut queue::Registration<'target, 'd, Tag::Lanes>,
        context: &Context<'_, 'd>,
    ) -> Result<(), capacity::Error> {
        let wake = context.completion();
        tag.register(&self.active, entry, &wake)
            .map_err(capacity::Error::Waiter)
    }

    pub(crate) fn cancel(&self, entry: &mut queue::Registration<'_, 'd, Tag::Lanes>) {
        self.active.cancel(entry);
    }

    pub(crate) fn wake_io(&self) {
        for conn in self.connection.as_ref() {
            conn.wake_one::<0>();
        }
    }

    pub(crate) fn wake(&self, tag: Tag) {
        tag.wake(&self.active);
    }

    pub(crate) fn wake_next(&self) {
        self.active.wake_next();
    }

    pub(crate) fn begin_drain(&self) {
        self.active.begin_drain();
        for conn in self.connection.as_ref() {
            conn.begin_drain();
        }
    }

    pub(crate) fn drain(&self, work: app::Work<'_, 'd>) {
        if self.active.drain_one(work) == wake::Drain::Exhausted {
            return;
        }
        for conn in self.connection.as_ref() {
            conn.drain_one(work);
        }
    }

    pub(crate) fn has_drain(&self) -> bool {
        (self.active.is_draining() && self.active.has_waiters())
            || self
                .connection
                .as_ref()
                .iter()
                .any(|queue| queue.is_draining() && queue.has_waiters())
    }

    pub(crate) fn has_active(&self) -> bool {
        self.active.has_waiters()
    }

    pub(crate) fn has_io(&self) -> bool {
        self.connection
            .as_ref()
            .iter()
            .any(queue::Queue::has_waiters)
    }
}

impl<'d, ID: Identity> Waiters<'d, ID, ()> {
    pub(crate) fn register_io<'target>(
        &'target self,
        entry: &mut queue::Registration<'target, 'd, Fixed<1>>,
        context: &Context<'_, 'd>,
    ) -> Result<(), resident::Reject> {
        let [conn] = &self.connection;
        let wake = context.completion();
        entry.try_register::<0>(conn, &wake)
    }
}

impl<'d, ID: Identity, Tag: net::PoolTag<'d, ID>> Stop for &Waiters<'d, ID, Tag> {
    fn stop(self) {
        self.begin_drain();
    }
}
