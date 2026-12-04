use std::{convert::Infallible, time};

use crate::{
    capacity,
    conn::{self, Kind},
};
use dope::{
    core::driver::{self, route::Identity, schedule::ready::wake::queue, storage},
    manifold::{
        app::{creation, receive},
        client::{
            close,
            conn::{Activation, CloseStatus, Id},
            port::{self, error},
            session::Input,
        },
    },
};
use dope_fiber::reply::{self, layout};
use o3::{
    base::cell::region,
    buffer::pool,
    depot::{capacity::Count, queue::resident::Fixed},
};

use crate::protocol::codec::output::Bound;

use crate::{
    config::{self, report},
    exchange::{request, reuse},
};

mod budgets;
mod claim;
mod outcome;
mod output;
pub(crate) mod pools;
mod queues;
mod tagged;
pub(crate) mod waiters;

pub(crate) use claim::Claim;
use claim::{Acquire, Arm};
pub(crate) use outcome::Outcome;
pub(crate) use output::publish;
pub(crate) use pools::Pool;
pub(crate) use queues::{PoolTag, ReadyQueue};
pub(crate) use tagged::Tagged;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Open {
    Transport(error::Open),
    Reply(reply::raw::Error),
}

impl Open {
    pub(crate) fn close(self) -> close::Directive {
        let reason = match self {
            Self::Transport(error::Open::Unknown | error::Open::Exhausted) => {
                close::Reason::Capacity(close::Capacity::Transport)
            }
            Self::Transport(error::Open::Occupied) => {
                close::Reason::Local(close::LocalOrigin::ResourceFailure)
            }
            Self::Reply(_) => close::Reason::Capacity(close::Capacity::IngressRetention),
        };
        close::Directive::cut_final(reason)
    }
}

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

pub(crate) struct Transport<'d, ID: Identity, Tag = (), E = Infallible, F = report::Never>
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
        } else if let Some(tag) = self.pool.input(region, id, input) {
            self.waiters.wake(tag);
        }
    }

    pub(crate) fn try_activate<R>(
        &self,
        io: &port::Port<'d, pool::Cursor, ID>,
        active: &Activation<'_, 'd, ID, R>,
    ) -> Result<(), Open> {
        let position = self.pool.directory.try_activate(io, active)?;
        let response = self.pool.lane(position);
        response.bind_retire(active.ready());
        Ok(())
    }
}

impl<'d, ID: Identity, E, F> Transport<'d, ID, (), E, F>
where
    F: report::Policy<E>,
{
    pub(crate) fn note_connect(
        &self,
        driver: &mut driver::Local<'d>,
        id: Id<'d, ID>,
    ) -> Result<(), Open> {
        let state = self.idle_policy.available(driver.driver_ref().clock());
        let token = driver.region_token();
        let reserve = self.pool.try_connect(id)?;
        self.pool.connect(reserve, token, (), state);
        self.waiters.wake(());
        self.waiters.wake_io();
        Ok(())
    }
}

impl<'d, ID: Identity, Tag: PoolTag<'d, ID>, E, F> Transport<'d, ID, Tag, E, F>
where
    F: report::Policy<E>,
{
    pub(crate) fn new(
        pool: pools::Pool<'d, ID, Tag, E, F>,
        active: queue::Queue<'d, Tag::Lanes>,
        connections: Tag::Connections,
        plan: Plan,
    ) -> Self {
        Self {
            pool,
            waiters: waiters::Waiters::new(active, connections),
            idle_policy: plan.idle_policy,
        }
    }
}

impl<'d, ID: Identity, E, F> Transport<'d, ID, (), E, F>
where
    F: report::Policy<E>,
{
    pub(crate) fn try_new(
        plan: Plan,
        waiters: usize,
        reports: F::Pool,
        context: &storage::Context<'_, 'd>,
        replies: reply::raw::Arena<
            'd,
            Outcome<'d, F::Stored>,
            reply::usage::Usage,
            Outcome<'d, F::Stored>,
            request::Kind,
        >,
    ) -> Result<Self, creation::Error> {
        let ready = queues::FixedReady::try_new(plan.pool.capacity(), context.region())
            .map_err(creation::Error::Allocation)?;
        let active = queue::Queue::try_new(context.driver(), waiters, Fixed::<1>)
            .map_err(creation::Error::Wake)?;
        let pool = pools::Pool::try_new(ready, reports, context.region(), replies)
            .map_err(creation::Error::Allocation)?;
        let connections = [queue::Queue::try_new(context.driver(), waiters, Fixed::<1>)
            .map_err(creation::Error::Wake)?];
        Ok(Self::new(pool, active, connections, plan))
    }
}
