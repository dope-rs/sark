use std::convert::Infallible;

use dope::{
    core::driver::{self, route::Identity, schedule::app},
    manifold::client::conn,
};
use dope_fiber::reply::{self, order::Depth};
use o3::{
    base::cell::region,
    depot::{self, arena::slab},
};

use crate::{
    capacity,
    config::report,
    exchange::net::{
        self, Lane, ReadyQueue as _,
        pools::{Entry, Pool, State, sealed::row},
    },
    exchange::reuse,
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
    pub(in crate::exchange::net::pools) id: conn::Id<'d, ID>,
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
        owner
            .ready_bound(row(&owner.entries, lane))?
            .available(token)
    }

    pub(in crate::exchange::net) const fn connection(&self) -> conn::Id<'d, ID> {
        self.id
    }

    pub(in crate::exchange::net::pools) fn entry(&self) -> &'s Entry<'d, ID, Tag, F::State<'d>> {
        row(
            &self.owner.entries,
            reply::raw::LaneIndex::from_conn(self.id.lane()),
        )
    }

    /// The lane borrows the arena that admitted this connection.
    pub(crate) fn lane(&self) -> Lane<'s, 'd, F::Stored> {
        reply::raw::Arena::lane(unsafe {
            depot::raw::Proof::new((
                &self.owner.responses,
                reply::raw::LaneIndex::from_conn(self.id.lane()),
            ))
        })
    }

    /// The entry and reply arena retire all stored errors before their report pool drops.
    pub(in crate::exchange::net::pools) fn arm(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> report::Arm<F::Stored> {
        unsafe { F::arm(&self.owner.reports, &self.entry().report, token) }
    }

    pub(in crate::exchange::net) fn submit(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        policy: reuse::Policy,
    ) -> Option<Tag> {
        let entry = self.entry();
        entry.admission.set(entry.admission.get().submitted(policy));
        self.schedule(token)
    }

    pub(in crate::exchange::net) fn complete(
        &self,
        driver: &mut driver::Local<'d>,
        budget: reuse::Budget,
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
        self.finish(driver.region_token(), access, depth)
    }

    pub(in crate::exchange::net) fn release(
        self,
        driver: &mut driver::Local<'d>,
        policy: reuse::Policy,
    ) -> Option<Tag> {
        let entry = self.entry();
        let reply = self.lane();
        let access = entry
            .admission
            .get()
            .released(policy, driver.driver_ref().clock());
        let depth = reply.depth(driver.region_token());
        self.finish(driver.region_token(), access, depth)
    }

    fn finish(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        access: reuse::Admission<'d>,
        depth: Depth,
    ) -> Option<Tag> {
        let entry = self.entry();
        let detailed =
            depth == Depth::ZERO && F::disarm(&entry.report, token) == report::Disarm::Detailed;
        entry.admission.set(access);
        if detailed {
            return None;
        }
        self.schedule(token)
    }

    fn schedule(&self, token: &mut region::Token<region::Identity<'d>>) -> Option<Tag> {
        if !matches!(self.entry().state.get(), State::Ready(..)) {
            return None;
        }
        self.available(token)
    }

    pub(in crate::exchange::net::pools) fn available(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Tag> {
        if !self.entry().admission.get().can_queue()
            || matches!(self.lane().admission(token), Err(slab::Vacancy::Full))
        {
            return None;
        }
        Some(self.enqueue(token))
    }

    pub(in crate::exchange::net::pools) fn enqueue(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Tag {
        let tag = self.tag;
        if self.owner.failure.get().is_none()
            && let Err(cause) = self.owner.ready.push_back(token, self.id, tag)
        {
            self.owner.failure.set(Some(cause));
        }
        tag
    }

    pub(in crate::exchange::net) fn seal(&self, token: &mut region::Token<region::Identity<'d>>) {
        let entry = self.entry();
        entry.admission.set(reuse::Admission::Sealed);
        self.owner.ready.remove(token, self.id);
    }

    pub(in crate::exchange::net) fn close(
        self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> conn::Id<'d, ID> {
        let id = self.id;
        let entry = self.entry();
        if matches!(entry.state.get(), State::Ready(..) | State::Receiving(..)) {
            entry.state.set(State::Closing(id, self.tag));
            self.lane().deactivate(token);
            entry.admission.set(reuse::Admission::Sealed);
            self.owner.ready.remove(token, self.id);
        }
        id
    }
}
