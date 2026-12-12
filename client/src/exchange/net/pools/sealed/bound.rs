use std::convert::Infallible;

use dope::core::driver::{self, route::Identity, schedule::app};
use dope_fiber::reply::{self, order::Depth};
use o3::{
    base::{cell::region, time::Positive},
    depot::{self, arena::slab, queue::links},
};

use crate::{
    config::report,
    exchange::capacity,
    exchange::net::reuse,
    exchange::net::{
        self, Lane,
        pools::{Entry, Pool, State, sealed::row},
    },
};

pub(crate) struct Bound<
    's,
    'd,
    ID: Identity,
    Tag: net::PoolTag<'d, ID>,
    E = Infallible,
    F: report::raw::Policy<E> = report::Never,
> {
    pub(in crate::exchange::net::pools) owner: &'s Pool<'d, ID, Tag, E, F>,
    pub(in crate::exchange::net::pools) index: reply::raw::LaneIndex,
    pub(in crate::exchange::net::pools) tag: Tag,
}

impl<'s, 'd, ID: Identity, Tag: net::PoolTag<'d, ID>, E, F: report::raw::Policy<E>>
    Bound<'s, 'd, ID, Tag, E, F>
{
    pub(crate) fn maintain(
        owner: &'s Pool<'d, ID, Tag, E, F>,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Tag> {
        let lane = owner.responses.maintain(work, token)?.index();
        let (_, tag) = row(&owner.entries, lane).ready()?;
        owner.bind(lane, tag).available()
    }

    pub(in crate::exchange::net::pools) fn entry(
        &self,
    ) -> &'s depot::raw::Node<Entry<'d, ID, Tag, F::State<'d>>> {
        row(&self.owner.entries, self.index)
    }

    /// The lane borrows the arena that admitted this connection.
    pub(crate) fn lane(&self) -> Lane<'s, 'd, F::Stored> {
        reply::raw::Arena::lane(unsafe {
            depot::raw::Proof::new((&self.owner.responses, self.index))
        })
    }

    /// The entry and reply arena retire all stored errors before their report pool drops.
    pub(in crate::exchange::net::pools) fn arm(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> report::Arm<F::Detail<'s>>
    where
        E: 's,
    {
        unsafe { F::arm(&self.owner.reports, &self.entry().report, token) }
    }

    pub(in crate::exchange::net) fn submit(self, policy: reuse::Policy) -> Option<Tag> {
        let entry = self.entry();
        entry.admission.set(entry.admission.get().submitted(policy));
        self.schedule()
    }

    pub(in crate::exchange::net) fn complete(
        &self,
        driver: &mut driver::Local<'d>,
        budget: Option<Positive>,
        cause: Option<capacity::Error>,
    ) -> Option<Tag> {
        let entry = self.entry();
        let reply = self.lane();
        let depth = match cause {
            Some(cause) => reply.fail_one(driver.region_token(), cause),
            None => reply::raw::Push::new(reply, driver.region_token()).complete(),
        };
        let access = entry
            .admission
            .get()
            .completed(budget, depth, driver.driver_ref().clock());
        entry.admission.set(access);
        self.finish(driver.region_token(), depth)
    }

    pub(in crate::exchange::net) fn release(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        net: &net::Transport<'d, ID, Tag, E, F>,
    ) {
        let depth = self.lane().depth(token);
        if let Some(tag) = self.finish(token, depth) {
            net.waiters.wake(tag);
        }
    }

    fn finish(&self, token: &mut region::Token<region::Identity<'d>>, depth: Depth) -> Option<Tag> {
        if depth == Depth::ZERO
            && F::disarm(&self.entry().report, token) == report::Disarm::Detailed
        {
            return None;
        }
        self.schedule()
    }

    fn schedule(&self) -> Option<Tag> {
        if !matches!(self.entry().state.get(), State::Ready(..)) {
            return None;
        }
        self.available()
    }

    pub(in crate::exchange::net::pools) fn available(&self) -> Option<Tag> {
        if !self.entry().admission.get().can_queue()
            || matches!(self.lane().admission(), Err(slab::Vacancy::Full))
        {
            return None;
        }
        Some(self.enqueue())
    }

    pub(in crate::exchange::net::pools) fn enqueue(&self) -> Tag {
        let index = links::Index::from(self.index);
        let hook = self.entry().hook();
        if !index.is_linked(hook) {
            unsafe {
                self.tag.head(&self.owner.origins).link_back::<0, _>(
                    &self.owner.entries[..],
                    index,
                    hook,
                );
            }
        }
        self.tag
    }

    pub(in crate::exchange::net::pools) fn remove(&self) {
        let index = links::Index::from(self.index);
        let hook = self.entry().hook();
        if index.is_linked(hook) {
            unsafe {
                self.tag
                    .head(&self.owner.origins)
                    .detach_hook::<false, 0, _>(&self.owner.entries[..], index, hook)
            }
            .0
            .idle();
        }
    }

    pub(in crate::exchange::net) fn seal(&self) {
        self.entry().admission.set(reuse::Admission::Sealed);
        self.remove();
    }

    pub(in crate::exchange::net) fn close(self, token: &mut region::Token<region::Identity<'d>>) {
        let entry = self.entry();
        if let State::Ready(id, _) | State::Receiving(id, _) = entry.state.get() {
            entry.state.set(State::Closing(id, self.tag));
            self.lane().deactivate(token);
            self.seal();
        }
    }
}
