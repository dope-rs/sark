use std::convert::Infallible;

use dope::core::driver::{self, route::Identity, schedule::app};
use dope_fiber::reply::{order::Depth, store};
use o3::{
    base::{cell::region, time::Positive},
    depot::{arena::slab, queue::links},
};

use crate::{
    config::report,
    exchange::capacity,
    exchange::net::reuse,
    exchange::net::{
        self, Lane,
        pools::{Entry, Pool, State},
    },
};

pub(crate) struct Bound<
    's,
    'd,
    ID: Identity,
    Tag: net::PoolTag<'d, ID>,
    E = Infallible,
    F: report::Policy<E> = report::Never,
> {
    pub(in crate::exchange::net::pools) owner: &'s Pool<'d, ID, Tag, E, F>,
    pub(in crate::exchange::net::pools) index: links::raw::Key<'d, Tag::Path>,
    pub(in crate::exchange::net::pools) tag: Tag,
}

impl<'s, 'd, ID: Identity, Tag: net::PoolTag<'d, ID>, E, F: report::Policy<E>>
    Bound<'s, 'd, ID, Tag, E, F>
{
    pub(crate) fn maintain(
        owner: &'s Pool<'d, ID, Tag, E, F>,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Tag> {
        let key = owner.responses.maintain(work, token)?;
        let (_, tag) = owner.entries.get(key).ready()?;
        owner.bind(key, tag).available()
    }

    pub(in crate::exchange::net::pools) fn entry(&self) -> &'s Entry<'d, ID, Tag, E, F> {
        self.owner.entries.get(self.index)
    }

    pub(crate) fn lane(&self) -> Lane<'s, 'd, F::Stored, Tag::Path> {
        self.owner.responses.lane(self.index)
    }

    pub(in crate::exchange::net::pools) fn arm(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> report::Arm<F::Detail<'s>>
    where
        E: 's,
    {
        F::arm(&self.owner.reports, &self.entry().report, token)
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
            None => store::Push::new(reply, driver.region_token()).complete(),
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
            tag.wake(&net.waiters);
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
        self.owner.entries.push_if_idle(self.tag.head(), self.index);
        self.tag
    }

    pub(in crate::exchange::net::pools) fn remove(&self) {
        self.owner.entries.remove(self.index);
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
