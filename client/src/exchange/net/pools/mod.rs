use std::{cell::Cell, convert::Infallible, marker, num::NonZero};

use crate::{
    config::report,
    conn::connect,
    exchange::net::{self, Responses, reuse},
    session::{Connector, route::Route},
};
use dope::{
    core::driver::{route::Identity, schedule::app},
    manifold::{
        client::{
            close,
            conn::{Id, Retired},
            port::error::Open,
            session::Input,
        },
        network::conn::egress,
    },
};
use dope_fiber::reply::{self, recv::attach};
use o3::{
    alloc::{self, array},
    base::{cell::region, time::Positive},
    depot,
};

mod sealed;
pub(crate) use sealed::{Connection, bound::Bound};

#[derive(Clone, Copy)]
enum State<P, T> {
    Vacant,
    Admitted(P),
    Ready(P, T),
    Receiving(P, T),
    Closing(P, T),
    Drained(P, T),
}

struct Entry<'d, ID: Identity, Tag: Copy, S> {
    admission: Cell<reuse::Admission<'d>>,
    state: Cell<State<Id<'d, ID>, Tag>>,
    report: S,
}

type Entries<T> = array::raw::Block<depot::raw::Node<T>, NonZero<u32>>;

pub(crate) struct Pool<'d, ID: Identity, Tag, E = Infallible, F = report::Never>
where
    Tag: net::PoolTag<'d, ID>,
    F: report::raw::Policy<E>,
{
    entries: Entries<Entry<'d, ID, Tag, F::State<'d>>>,
    pub(crate) origins: Tag::Origins,
    live: Cell<u32>,
    responses: Responses<'d, F::Stored>,
    reports: F::Pool,
    policy: marker::PhantomData<fn(E) -> F>,
}

impl<'d, ID: Identity, Tag, E, F> Pool<'d, ID, Tag, E, F>
where
    Tag: net::PoolTag<'d, ID>,
    F: report::raw::Policy<E>,
{
    pub(crate) fn try_new(
        origins: Tag::Origins,
        reports: F::Pool,
        token: &region::Token<region::Identity<'d>>,
        replies: Responses<'d, F::Stored>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: array::raw::Block::try_new(replies.capacity(), ())?.init(|index| {
                depot::raw::Node::vacant(
                    Entry {
                        admission: Cell::new(reuse::Admission::Sealed),
                        state: Cell::new(State::Vacant),
                        report: F::vacant(token),
                    },
                    index as u32,
                    u32::MAX,
                )
            }),
            origins,
            live: Cell::new(0),
            responses: replies,
            reports,
            policy: marker::PhantomData,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.live.get() as usize
    }

    pub(crate) fn idle_window(&self, index: usize) -> Option<Positive> {
        self.entries.get(index)?.admission.get().idle_window()
    }

    pub(crate) fn responses(&self) -> &Responses<'d, F::Stored> {
        &self.responses
    }

    pub(crate) fn try_current(
        &self,
        id: Id<'d, ID>,
    ) -> Result<Bound<'_, 'd, ID, Tag, E, F>, connect::Open> {
        let row = self.entries.get(id.index().into_usize());
        match row.map(|entry| entry.state.get()) {
            Some(
                State::Ready(pos, tag)
                | State::Receiving(pos, tag)
                | State::Closing(pos, tag)
                | State::Drained(pos, tag),
            ) if pos == id => Ok(Bound {
                owner: self,
                id,
                tag,
            }),
            _ => Err(connect::Open::Transport(Open::Unknown)),
        }
    }

    fn ready_bound(
        &self,
        entry: &Entry<'d, ID, Tag, F::State<'d>>,
    ) -> Option<Bound<'_, 'd, ID, Tag, E, F>> {
        match entry.state.get() {
            State::Ready(id, tag) => Some(Bound {
                owner: self,
                id,
                tag,
            }),
            _ => None,
        }
    }

    /// Blocked input must settle before registration can resume.
    pub(crate) fn input(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        id: Id<'d, ID>,
        input: Input,
    ) -> Option<Tag> {
        let bound = self.try_current(id).ok()?;
        let entry = bound.entry();
        match (entry.state.get(), input) {
            (State::Ready(position, tag), Input::Yield | Input::Blocked) => {
                entry.state.set(State::Receiving(position, tag));
                bound.remove();
                None
            }
            (State::Receiving(position, tag), Input::Empty | Input::Partial) => {
                entry.state.set(State::Ready(position, tag));
                bound.available(token)
            }
            _ => None,
        }
    }

    pub(crate) fn begin_close(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        id: Id<'d, ID>,
    ) {
        let Ok(bound) = self.try_current(id) else {
            return;
        };
        bound.close(token);
    }

    pub(crate) fn failed(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        id: Id<'d, ID>,
        cause: report::Failure<E>,
    ) {
        let Ok(bound) = self.try_current(id) else {
            return;
        };
        F::failed(&bound.entry().report, token, cause);
    }

    pub(crate) fn retire(
        &self,
        id: Id<'d, ID>,
        work: app::Work<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
        reason: close::Reason,
    ) -> egress::Cleared {
        let Ok(bound) = self.try_current(id) else {
            return egress::Cleared::Done;
        };
        let entry = bound.entry();
        let position = bound.connection();
        let tag = bound.tag;
        let reply = bound.lane();
        bound.close(token);
        if matches!(entry.state.get(), State::Drained(..)) {
            return egress::Cleared::Done;
        }
        let progress = F::retire(&entry.report, token, reply, work, reason);
        match progress {
            reply::Progress::Complete(_) => {
                entry.state.set(State::Drained(position, tag));
                egress::Cleared::Done
            }
            reply::Progress::Pending(_) => egress::Cleared::Retry,
        }
    }

    /// Transport retirement precedes report reclamation and slot reuse.
    pub(crate) fn finish_close<'s, P, O>(
        source: &Connector<'s, ID, P, O>,
        drained: Retired<'d, ID, Connector<'s, ID, P, O>>,
        token: &mut region::Token<region::Identity<'d>>,
    ) where
        P: Route<'s, 'd, ID, Tag = Tag, Error = E, Failure = F>,
    {
        let pool = &source.root.protocol().transport.pool;
        let id = drained.connection();
        let Some(entry) = pool.entries.get(id.index().into_usize()) else {
            return;
        };
        match entry.state.get() {
            State::Admitted(position) if position == id => {}
            State::Drained(position, _) if position == id => {
                pool.live.set(pool.live.get() - 1);
            }
            _ => return,
        }
        F::clear(&entry.report, token);
        entry.state.set(State::Vacant);
    }

    pub(in crate::exchange::net) fn arm<'s>(
        &'s self,
        token: &mut region::Token<region::Identity<'d>>,
        id: Id<'d, ID>,
    ) -> net::Arm<Bound<'s, 'd, ID, Tag, E, F>, F::Detail<'s>>
    where
        E: 's,
    {
        if self.responses.is_exhausted() {
            return net::Arm::Reply(attach::Error::IdentityExhausted);
        }
        let Some(bound) = self
            .entries
            .get(id.index().into_usize())
            .and_then(|row| self.ready_bound(row))
        else {
            return net::Arm::Missing;
        };
        if bound.connection() != id {
            return net::Arm::Missing;
        }
        match bound.arm(token) {
            report::Arm::Ready => net::Arm::Ready(bound),
            report::Arm::Exhausted => net::Arm::FailureReport(bound),
            report::Arm::Failed(error) => net::Arm::Failed(error),
        }
    }
}
