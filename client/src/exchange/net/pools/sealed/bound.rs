use std::convert::Infallible;

use dope::{
    core::driver::{self, route::Identity, schedule::app},
    manifold::client::{close, conn, deadline, port},
};
use dope_fiber::reply::{self, order::Depth, recv::attach};
use o3::{
    base::{cell::region, time::Positive},
    buffer::pool,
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
    pub(in crate::exchange::net::pools) id: conn::Id<'d, ID>,
    pub(in crate::exchange::net::pools) tag: Tag,
}

impl<'s, 'd, ID: Identity, Tag: net::PoolTag<'d, ID>, E, F: report::raw::Policy<E>>
    Bound<'s, 'd, ID, Tag, E, F>
{
    /// Visits ready slots once and preserves FIFO on report exhaustion.
    pub(in crate::exchange::net) fn acquire(
        owner: &'s Pool<'d, ID, Tag, E, F>,
        driver: &mut driver::Local<'d>,
        tag: Tag,
        io: &port::Port<'d, pool::Cursor, ID>,
    ) -> net::Acquire<Self, F::Detail<'s>>
    where
        E: 's,
    {
        if owner.responses.is_exhausted() {
            return net::Acquire::Reply(attach::Error::IdentityExhausted);
        }
        let mut now = None;
        let mut first = None;
        let mut blocked = false;
        let head = tag.head(&owner.origins);
        while let Some(index) = head.first() {
            if first == Some(index) {
                break;
            }
            let entry = unsafe { owner.entries.get_unchecked(index.get()) };
            unsafe { head.detach_hook::<true, 0, _>(&owner.entries[..], index, entry.hook()) }
                .0
                .idle();
            let Some(bound) = owner.ready_bound(entry) else {
                continue;
            };
            match entry
                .admission
                .get()
                .claim(&mut now, driver.driver_ref().clock())
            {
                reuse::Claim::Ready => {}
                reuse::Claim::Expired => {
                    let id = bound.close(driver.region_token());
                    io.close(
                        id,
                        close::Directive::reconnect(close::Reason::Timeout(
                            deadline::Kind::Lifetime,
                        )),
                    );
                    continue;
                }
                reuse::Claim::Unavailable => continue,
            }
            let reply = bound.lane();
            match reply.admission(driver.region_token()) {
                Err(slab::Vacancy::IdentityExhausted) => {
                    return net::Acquire::Reply(attach::Error::IdentityExhausted);
                }
                Err(slab::Vacancy::Full) => continue,
                Ok(_) => {}
            }
            match bound.arm(driver.region_token()) {
                report::Arm::Ready => {
                    return net::Acquire::Ready(bound);
                }
                report::Arm::Failed(error) => return net::Acquire::Failed(error),
                report::Arm::Exhausted => {
                    blocked = true;
                    bound.enqueue();
                    first.get_or_insert(index);
                }
            }
        }
        if blocked {
            net::Acquire::FailureReport
        } else {
            net::Acquire::Pending
        }
    }

    pub(crate) fn maintain(
        owner: &'s Pool<'d, ID, Tag, E, F>,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Tag> {
        let lane = owner.responses.maintain(work, token)?.index();
        let entry = row(&owner.entries, lane);
        owner.ready_bound(entry)?.available(token)
    }

    pub(in crate::exchange::net) const fn connection(&self) -> conn::Id<'d, ID> {
        self.id
    }

    pub(in crate::exchange::net::pools) fn entry(
        &self,
    ) -> &'s depot::raw::Node<Entry<'d, ID, Tag, F::State<'d>>> {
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
    ) -> report::Arm<F::Detail<'s>>
    where
        E: 's,
    {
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
        Some(self.enqueue())
    }

    pub(in crate::exchange::net::pools) fn enqueue(&self) -> Tag {
        let index = links::Index::from(self.id.index());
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
        let index = links::Index::from(self.id.index());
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

    pub(in crate::exchange::net) fn close(
        self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> conn::Id<'d, ID> {
        let id = self.id;
        let entry = self.entry();
        if matches!(entry.state.get(), State::Ready(..) | State::Receiving(..)) {
            entry.state.set(State::Closing(id, self.tag));
            self.lane().deactivate(token);
            self.seal();
        }
        id
    }
}
