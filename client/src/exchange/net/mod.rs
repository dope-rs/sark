use std::{convert::Infallible, marker::PhantomData, time};

use crate::{
    conn::{self, Kind, connect},
    exchange::capacity,
};
use dope::{
    core::driver::{self, route::Identity, schedule::ready::wake::queue, storage},
    manifold::{
        app::{creation, receive},
        client::{
            close,
            conn::{CloseStatus, Id},
            session::Input,
        },
    },
};
use dope_fiber::reply::{
    layout, store,
    usage::{self, Usage},
};
use o3::{
    base::cell::region,
    depot::{
        capacity::Count,
        queue::{links, resident::Fixed},
    },
};

use crate::{
    config::{self, report},
    exchange::{Responses, request},
    protocol::{
        self,
        codec::output::{Bound, Completion},
        response::Event,
    },
};
use reuse::Reuse;
use sark_core::http::h1::framing;

mod budgets;
mod outcome;
pub(crate) mod pools;
mod queues;
pub(crate) mod reuse;
pub(crate) mod waiters;

pub(crate) use outcome::Outcome;
pub(crate) use pools::Claim;
pub(crate) use queues::PoolTag;

type Lane<'s, 'd, D, P> =
    store::Lane<'s, 'd, Outcome<'d, D>, Usage, Outcome<'d, D>, request::Kind, false, 1, P>;

#[must_use = "close cause and category must be handled"]
pub(crate) enum Close<E> {
    Capacity(capacity::Error),
    Transport(conn::Error<E>),
}

impl<E> Close<E> {
    pub(crate) const fn from(reason: close::Reason) -> Self {
        use close::{Capacity, Reason};

        let kind = match reason {
            Reason::Capacity(Capacity::IngressStaging)
            | Reason::Ingress(receive::Failure::ParseCapacity | receive::Failure::FinishCapacity) =>
            {
                return Self::Capacity(capacity::Error::ResponseStaging);
            }
            Reason::Capacity(Capacity::IngressRetention) => {
                return Self::Capacity(capacity::Error::ResponseRetention);
            }
            Reason::Capacity(Capacity::Transport) => {
                return Self::Capacity(capacity::Error::Transport);
            }
            Reason::Capacity(Capacity::IdentityExhausted) => {
                return Self::Capacity(capacity::Error::IdentityExhausted);
            }
            Reason::Receive(error) => return Self::Transport(conn::Error::Park(error)),
            Reason::Ingress(error) => return Self::Transport(conn::Error::Ingress(error)),
            Reason::Egress(error) => return Self::Transport(conn::Error::Egress(error)),
            Reason::Remote => Kind::RemoteEof,
            Reason::Protocol => Kind::Protocol,
            Reason::Transport => Kind::Transport,
            Reason::Timeout(kind) => Kind::Timeout(kind),
            Reason::EndpointRetired => Kind::EndpointRetired,
            Reason::Local(origin) => Kind::Local(origin),
        };
        Self::Transport(conn::Error::Classified(kind))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Plan {
    pool: budgets::Plan,
    idle_policy: reuse::Policy,
}

impl Plan {
    pub(crate) const fn reports(&self) -> Count {
        self.pool.report_capacity
    }

    pub(crate) const fn arena(&self) -> layout::Layout {
        self.pool.arena
    }

    pub(crate) fn new(
        capacity: usize,
        entries: usize,
        bytes: usize,
        output: Bound,
        idle: time::Duration,
        reports: Count,
    ) -> Result<Self, config::Error> {
        Ok(Self {
            pool: budgets::Plan::new(capacity, entries, bytes, output, reports)?,
            idle_policy: reuse::Policy::new(idle),
        })
    }
}

pub(crate) struct Transport<'d, ID: Identity, Tag, E = Infallible, F = report::Never>
where
    Tag: PoolTag<'d, ID>,
    F: report::Policy<E>,
{
    pub(crate) pool: pools::Pool<'d, ID, Tag, E, F>,
    pub(crate) waiters: waiters::Waiters<'d, ID, Tag>,
    idle_policy: reuse::Policy,
}

impl<'d, ID: Identity, Tag: PoolTag<'d, ID>, E, F> Transport<'d, ID, Tag, E, F>
where
    F: report::Policy<E>,
{
    pub(crate) fn input(
        &self,
        id: Id<'d, ID>,
        input: Input,
        close: CloseStatus,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        if !matches!(close, CloseStatus::Open) {
            self.pool.begin_close(region, id);
        } else if let Some(tag) = self.pool.input(id, input) {
            tag.wake(&self.waiters);
        }
    }

    pub(crate) fn observe_head(
        &self,
        current: &pools::Bound<'_, 'd, ID, Tag, E, F>,
        reuse: &mut Reuse,
        control: Option<framing::Control>,
    ) {
        if let Some(control) = control {
            reuse.pending = self.idle_policy.admit(control);
            if reuse.pending.is_none() {
                current.seal();
            }
        }
    }

    pub(crate) fn publish<const N: usize>(
        &self,
        current: &pools::Bound<'_, 'd, ID, Tag, E, F>,
        events: [Option<Result<Event<'d>, protocol::Error>>; N],
        status: Completion,
        reuse: &mut Reuse,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) {
        let mut cause = None;
        for event in events.into_iter().flatten() {
            if event.is_err() {
                reuse.pending = None;
                current.seal();
            }
            let outcome = match event {
                Ok(event) => Outcome::Event(event),
                Err(error) => Outcome::Error(error),
            };
            let Err(rejected) =
                store::Push::new(current.lane(), driver.region_token()).try_push(outcome)
            else {
                continue;
            };
            reuse.pending = None;
            current.seal();
            cause = Some(match rejected {
                usage::InsertError::Backpressure { cause, .. } => {
                    capacity::Error::ResponseBackpressure(cause)
                }
                usage::InsertError::Capacity { cause, .. } => {
                    capacity::Error::ResponseCapacity(cause)
                }
                usage::InsertError::Front { front, .. } => capacity::Error::ResponseFront(front),
            });
            break;
        }
        if cause.is_none() && matches!(status, Completion::Pending) {
            return;
        }
        let budget = reuse.pending.take();
        if let Some(tag) = current.complete(driver, budget, cause) {
            tag.wake(&self.waiters);
        }
        if budget.is_none() {
            close.request(close::Directive::reconnect(close::Reason::Local(
                close::LocalOrigin::ScheduledRotation,
            )));
        }
    }
    pub(crate) fn new(
        pool: pools::Pool<'d, ID, Tag, E, F>,
        active: queue::Queue<'d, Tag::Lanes>,
        conns: Tag::Connections,
        plan: Plan,
    ) -> Self {
        Self {
            pool,
            waiters: waiters::Waiters::new(active, conns),
            idle_policy: plan.idle_policy,
        }
    }
}

impl<'d, ID: Identity, P, E, F> Transport<'d, ID, PhantomData<P>, E, F>
where
    F: report::Policy<E>,
{
    pub(crate) fn note_connect(
        &self,
        driver: &mut driver::Local<'d>,
        id: Id<'d, ID>,
    ) -> Result<(), connect::Open> {
        let state = self.idle_policy.available(driver.driver_ref().clock());
        let token = driver.region_token();
        let tag = PhantomData;
        pools::Connection::reserve(&self.pool, id, token)?.connect(tag, state);
        tag.wake(&self.waiters);
        self.waiters.wake_io();
        Ok(())
    }

    pub(crate) fn try_new(
        plan: Plan,
        waiters: usize,
        reports: F::Pool,
        context: &storage::Context<'_, 'd>,
        replies: Responses<'d, F::Stored, P>,
        rows: links::raw::Plan<'d, P>,
    ) -> Result<Self, creation::Error> {
        let active = queue::Queue::try_new(context.driver(), waiters, Fixed::<1>)
            .map_err(creation::Error::Wake)?;
        let pool = pools::Pool::try_new((), reports, context.region(), replies, rows)
            .map_err(creation::Error::Allocation)?;
        let conns = [queue::Queue::try_new(context.driver(), waiters, Fixed::<1>)
            .map_err(creation::Error::Wake)?];
        Ok(Self::new(pool, active, conns, plan))
    }
}
