use std::{cell::Cell, convert::Infallible, marker::PhantomData};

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
use dope_fiber::reply;
use o3::{
    alloc,
    base::{cell::region, time::Positive},
    depot::queue::links,
};

mod sealed;
pub(crate) use sealed::{Connection, bound::Bound, claim::Claim};

#[derive(Clone, Copy)]
enum State<P, T> {
    Vacant,
    Admitted(P),
    Ready(P, T),
    Receiving(P, T),
    Closing(P, T),
    Drained(P, T),
}

struct Entry<'d, ID: Identity, Tag: Copy, E, F: report::Policy<E>> {
    admission: Cell<reuse::Admission<'d>>,
    state: Cell<State<Id<'d, ID>, Tag>>,
    report: F::State<'d>,
}

impl<'d, ID: Identity, Tag: Copy, E, F: report::Policy<E>>
    From<&region::Token<region::Identity<'d>>> for Entry<'d, ID, Tag, E, F>
{
    fn from(token: &region::Token<region::Identity<'d>>) -> Self {
        Self {
            admission: Cell::new(reuse::Admission::Sealed),
            state: Cell::new(State::Vacant),
            report: F::vacant(token),
        }
    }
}

impl<'d, ID: Identity, Tag: Copy, E, F: report::Policy<E>> Entry<'d, ID, Tag, E, F> {
    fn ready(&self) -> Option<(Id<'d, ID>, Tag)> {
        match self.state.get() {
            State::Ready(id, tag) => Some((id, tag)),
            _ => None,
        }
    }
}

pub(crate) struct Pool<'d, ID: Identity, Tag, E = Infallible, F = report::Never>
where
    Tag: net::PoolTag<'d, ID>,
    F: report::Policy<E>,
{
    entries: links::raw::Rows<'d, Tag::Path, Entry<'d, ID, Tag, E, F>, Tag::Head>,
    pub(crate) origins: Tag::Origins,
    live: Cell<u32>,
    responses: Responses<'d, F::Stored, Tag::Path>,
    reports: F::Pool,
}

impl<'d, ID: Identity, Tag, E, F> Pool<'d, ID, Tag, E, F>
where
    Tag: net::PoolTag<'d, ID>,
    F: report::Policy<E>,
{
    pub(crate) fn try_new(
        origins: Tag::Origins,
        reports: F::Pool,
        token: &region::Token<region::Identity<'d>>,
        replies: Responses<'d, F::Stored, Tag::Path>,
        rows: links::raw::Plan<'d, Tag::Path, Tag::Head>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: links::raw::Rows::try_new(rows, token)?,
            origins,
            live: Cell::new(0),
            responses: replies,
            reports,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.live.get() as usize
    }

    pub(crate) fn idle_window(&self, index: usize) -> Option<Positive> {
        self.entries.select(index)?.1.admission.get().idle_window()
    }

    pub(crate) fn responses(&self) -> &Responses<'d, F::Stored, Tag::Path> {
        &self.responses
    }

    pub(crate) fn try_current(
        &self,
        id: Id<'d, ID>,
    ) -> Result<Bound<'_, 'd, ID, Tag, E, F>, connect::Open> {
        let (index, entry) = self
            .entries
            .select(id.index().into_usize())
            .ok_or(connect::Open::Transport(Open::Unknown))?;
        match entry.state.get() {
            State::Ready(pos, tag)
            | State::Receiving(pos, tag)
            | State::Closing(pos, tag)
            | State::Drained(pos, tag)
                if pos == id =>
            {
                Ok(self.bind(index, tag))
            }
            _ => Err(connect::Open::Transport(Open::Unknown)),
        }
    }

    fn bind(
        &self,
        index: links::raw::Key<'d, Tag::Path>,
        tag: Tag,
    ) -> Bound<'_, 'd, ID, Tag, E, F> {
        Bound {
            owner: self,
            index,
            tag,
        }
    }

    /// Blocked input must settle before registration can resume.
    pub(crate) fn input(&self, id: Id<'d, ID>, input: Input) -> Option<Tag> {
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
                bound.available()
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
        let tag = bound.tag;
        let reply = bound.lane();
        bound.close(token);
        if matches!(entry.state.get(), State::Drained(..)) {
            return egress::Cleared::Done;
        }
        let progress = F::retire(&entry.report, token, reply, work, reason);
        match progress {
            reply::Progress::Complete(_) => {
                entry.state.set(State::Drained(id, tag));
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
        let Some((_, entry)) = pool.entries.select(id.index().into_usize()) else {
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
}

impl<'d, ID: Identity, P, E, F: report::Policy<E>> Pool<'d, ID, PhantomData<P>, E, F> {
    pub(crate) fn has_ready(&self) -> bool {
        !self.entries.is_empty(().into())
    }
}
