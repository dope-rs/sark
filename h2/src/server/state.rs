//! Private connection state shared by H2 execution adapters.

use core::{fmt, marker};
use o3::buffer::storage::Shared;

use dope::core::driver::route::Identity;
use dope::core::driver::schedule::clock;
use dope::manifold::network::{
    conn::egress::exec, listener::conn, listener::conn::deadline::Error, wire,
};
use dope::net::link::egress::data;

use o3::buffer::resident;
use sark_core::{
    deadline::{self, timeline::Transition},
    life::{self, audit, exchange::Id},
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{event, machine},
    server::task::timers::{self, Transitions},
    stream,
};

pub struct Projection<'a, 'd, M, D> {
    pub(in crate::server) mode: &'a mut M,
    timer: Option<&'a mut timers::Controller<'d>>,
    now: clock::Moment<'d>,
    change: timers::Change,
    error: Option<deadline::Error<stream::Key>>,
    marker: marker::PhantomData<fn(&mut D)>,
}

impl<'a, 'd, M, D> Projection<'a, 'd, M, D>
where
    D: timers::Policy<'d>,
{
    pub(crate) fn new(
        mode: &'a mut M,
        state: &'a mut D::State,
        now: clock::Moment<'d>,
        policy: &D,
    ) -> Self {
        let timer = if D::ENABLED {
            policy.controller(state)
        } else {
            None
        };
        Self {
            mode,
            timer,
            now,
            change: timers::Change::Unchanged,
            error: None,
            marker: marker::PhantomData,
        }
    }

    pub(crate) fn finish(self) -> (timers::Change, Option<deadline::Error<stream::Key>>) {
        (self.change, self.error)
    }

    pub(crate) fn poll_due(&mut self) -> deadline::Poll<timers::Due> {
        if !D::ENABLED {
            return deadline::Poll::Idle;
        }
        let Some(timer) = self.timer.as_mut() else {
            return deadline::Poll::Idle;
        };
        let result = timer.poll_due(self.now);
        match result {
            deadline::Poll::Renewed | deadline::Poll::Expired(_) => {
                self.change = timers::Change::Changed;
            }
            deadline::Poll::Idle => {}
        }
        result
    }

    pub(crate) fn observe_head<F, E: event::Evidence>(
        &mut self,
        conn: &machine::Connection<
            'd,
            crate::ServerRole,
            F,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            E,
        >,
    ) where
        F: rules::Policy,
    {
        if !D::ENABLED {
            return;
        }
        let Some(timer) = self.timer.as_mut() else {
            return;
        };
        let result = timer.observe_head(conn, self.now);
        self.apply(result);
    }

    fn apply(&mut self, result: Result<timers::Change, deadline::Error<stream::Key>>) {
        match result {
            Ok(timers::Change::Changed) => self.change = timers::Change::Changed,
            Ok(timers::Change::Unchanged) => {}
            Err(error) => self.error = Some(error),
        }
    }

    fn project<C: Copy>(&mut self, event: life::Event<C, stream::Key>) {
        if !D::ENABLED {
            return;
        }
        let (exchange, step) = match event {
            life::Event::ExchangeOpened(exchange) => (exchange, Transition::Open),
            life::Event::HeadAdmitted(exchange) => (exchange, Transition::HeadAdmitted),
            life::Event::InputFinished(exchange) => (exchange, Transition::InputFinished),
            life::Event::ResponseCommitted { exchange, .. } => {
                (exchange, Transition::ResponseCommitted)
            }
            life::Event::ExchangeRetired(exchange) => (exchange, Transition::Retired),
            life::Event::BuildReady(exchange) => (exchange, Transition::HandlerStarted),
            _ => return,
        };
        self.transition(exchange.stream(), step);
    }
}

impl<'d, C, M, D> life::Mode<C, stream::Key> for Projection<'_, 'd, M, D>
where
    C: Copy,
    M: life::Mode<C, stream::Key>,
    D: timers::Policy<'d>,
{
    const ENABLED: bool = M::ENABLED;

    type Retention = M::Retention;
    type Observer = Self;

    type Body<'a>
        = M::Body<'a>
    where
        Self: 'a,
        C: 'a;

    fn observer(&mut self) -> Option<&mut Self::Observer> {
        Some(self)
    }

    fn audit<F>(&mut self, conn: C, project: F)
    where
        F: FnOnce() -> audit::Snapshot,
    {
        self.mode.audit(conn, project);
    }

    fn body<'a>(&'a mut self, exchange: Id<C, stream::Key>) -> Self::Body<'a>
    where
        C: 'a,
    {
        self.mode.body(exchange)
    }
}

impl<'d, C, M, D> life::Observer<C, stream::Key> for Projection<'_, 'd, M, D>
where
    C: Copy,
    M: life::Mode<C, stream::Key>,
    D: timers::Policy<'d>,
{
    fn observe(&mut self, event: life::Event<C, stream::Key>) {
        self.project(event);
        self.mode.observe(event);
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        if let Some(observer) = self.mode.observer() {
            life::Observer::diagnostic(observer, cause);
        }
    }

    fn audit(&mut self, conn: C, state: audit::Snapshot) {
        if let Some(observer) = self.mode.observer() {
            life::Observer::audit(observer, conn, state);
        }
    }
}

impl<'d, M, D> Transitions for Projection<'_, 'd, M, D>
where
    D: timers::Policy<'d>,
{
    const ENABLED: bool = D::ENABLED;

    fn transition(&mut self, key: stream::Key, step: Transition) {
        if !D::ENABLED {
            return;
        }
        let Some(timer) = self.timer.as_mut() else {
            return;
        };
        let result = timer.transition(key, step, self.now);
        self.apply(result);
    }

    fn cancel(&mut self, key: stream::Key) {
        if D::ENABLED
            && let Some(timer) = self.timer.as_mut()
            && timer.cancel(key) == timers::Change::Changed
        {
            self.change = timers::Change::Changed;
        }
    }
}

const _: () = assert!(core::mem::size_of::<Option<stream::Key>>() == core::mem::size_of::<u64>());

pub(crate) fn try_sync<'d, ID: Identity, W, B, K: Copy, M: exec::Mode>(
    deadline: Option<clock::Deadline<'d>>,
    conn: &mut conn::Ctx<'_, '_, 'd, ID, W, B, K, M>,
) -> Result<(), Error>
where
    W: wire::Spec + 'd,
    B: data::raw::Payload<'d>,
{
    let Some(deadline) = deadline else {
        conn.cancel();
        return Ok(());
    };
    conn.try_arm(deadline)
}
