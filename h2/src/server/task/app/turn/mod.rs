use crate::server::app as semantic;
use o3::mem::quota::Admission;
pub(in crate::server::task) mod schedule;

use std::{marker, pin};

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::app;
use dope::manifold::network::listener::conn;
use dope::manifold::network::wire;
use sark_core::manifold::{schedule::Egress, server::drain};

use crate::{
    conn::Error,
    server::{
        runtime::{app::Fault, input},
        state::Transitions,
        task::*,
    },
};

pub(super) struct Ready {
    pub(super) build: bool,
    pub(super) task: bool,
    pub(super) input: bool,
    pub(super) output: bool,
}

enum Pump {
    Round,
    Single,
}

pub enum Outcome {
    Idle,
    Wake,
    Account,
}

pub struct Turn<'a, 'work, 'd, ID: Identity + 'd, R, Q, W, A, P, G>
where
    R: crate::server::task::TaskCases<'d, ID>,
    A: semantic::Select<'d, R, G>,
{
    http: (
        pin::Pin<&'a mut R>,
        &'a mut registry::Table,
        &'a mut registry::Index<R::Task>,
        &'a mut Requests<'d, R, 9>,
        &'a mut Q,
        crate::server::Config,
    ),
    owner: conn::Id<'d, ID>,
    parent: dope::core::driver::schedule::ready::Target<'d>,
    connection:
        &'a mut crate::server::runtime::Connection<'d, A, crate::conn::event::Retirement, G>,
    work: app::Work<'work, 'd>,
    driver: &'a mut driver::Local<'d>,
    ready: Ready,
    service: &'a mut A,
    service_state: &'a mut A::State,
    fault: &'a mut P,
    wire: marker::PhantomData<fn() -> (W, G)>,
}

impl<'a, 'work, 'd, ID: Identity + 'd, R, Q, W, A, P, G> Turn<'a, 'work, 'd, ID, R, Q, W, A, P, G>
where
    R: crate::server::task::TaskCases<'d, ID>,
    A: semantic::Select<'d, R, G>,
    W: wire::Spec,
    Q: Transitions<conn::Id<'d, ID>>,
    P: Fault<'d, W, A::Failure, ID, Build<A::Build>>,
{
    pub(super) fn new(
        http: (
            pin::Pin<&'a mut R>,
            &'a mut registry::Table,
            &'a mut registry::Index<R::Task>,
            &'a mut Requests<'d, R, 9>,
            &'a mut Q,
            crate::server::Config,
        ),
        owner: conn::Id<'d, ID>,
        parent: dope::core::driver::schedule::ready::Target<'d>,
        connection: &'a mut crate::server::runtime::Connection<
            'd,
            A,
            crate::conn::event::Retirement,
            G,
        >,
        work: app::Work<'work, 'd>,
        driver: &'a mut driver::Local<'d>,
        ready: Ready,
        service: &'a mut A,
        service_state: &'a mut A::State,
        fault: &'a mut P,
    ) -> Self {
        Self {
            http,
            owner,
            parent,
            connection,
            work,
            driver,
            ready,
            service,
            service_state,
            fault,
            wire: marker::PhantomData,
        }
    }

    fn build(&mut self) -> Admission<Result<Outcome, semantic::Error<A::Failure>>> {
        if !self.ready.build {
            return Admission::Empty;
        }
        if self.work.permit().is_none() {
            self.parent.wake();
            return Admission::Exhausted;
        }
        let mut bindings = (
            self.http.0.as_mut(),
            &mut *self.http.1,
            &mut *self.http.2,
            self.parent,
        );
        self.http.3.build(
            self.connection,
            self.owner,
            &mut bindings,
            self.http.5,
            self.http.4,
            self.fault,
        );

        Admission::Item(Ok(Outcome::Wake))
    }

    fn task(&mut self) -> Admission<Result<Outcome, semantic::Error<A::Failure>>> {
        if !self.ready.task {
            return Admission::Empty;
        }
        if !self.has_budget() {
            return Admission::Exhausted;
        }
        let mut turn = semantic::Turn::new(self.owner, self.work, self.parent, self.driver);
        let progress = self.http.3.batch::<_, _, A, G, _>(
            self.http.0.as_mut(),
            self.connection,
            self.http.1,
            self.http.2,
            self.http.4,
            self.http.5,
            &mut turn,
            self.fault,
        );
        if progress.is_exhausted() || self.connection.ingress().is_blocked() {
            self.parent.wake();
        }
        Admission::Item(Ok(Outcome::Wake))
    }

    fn ingress(&mut self) -> Admission<Result<Outcome, semantic::Error<A::Failure>>> {
        if !self.ready.input {
            return Admission::Empty;
        }
        if !self.has_budget() {
            return Admission::Exhausted;
        }
        let id = self.owner;
        let turn = semantic::Turn::new(id, self.work, self.parent, self.driver);
        let result = input::Read::<A, crate::conn::event::Retirement, _, _, _, G> {
            connection: self.connection,
            http: &mut self.http,
            turn,
            egress: Egress::Unchanged,
            report: self.fault,
        }
        .resume::<W>(self.service, self.service_state);
        let outcome = match drain::Progress::error(result, self.parent) {
            None => Ok(Outcome::Account),
            Some(semantic::Error::Connection(error))
                if error.is_pressure()
                    && self.connection.ingress().is_blocked()
                    && (!self.connection.output().is_empty()
                        || <R::Work as Schedule<'d, ID, R>>::is_ready(
                            self.http.3,
                            self.connection,
                        )) =>
            {
                Ok(Outcome::Wake)
            }
            Some(error) => Err(error),
        };
        Admission::Item(outcome)
    }

    fn egress(&mut self, pump: Pump) -> Admission<Result<Outcome, semantic::Error<A::Failure>>> {
        if !self.ready.output {
            return Admission::Empty;
        }
        if !self.has_budget() {
            return Admission::Exhausted;
        }
        if !A::ENABLED {
            self.http.3.flow_wakes(self.connection);
        }
        let mut bindings = (
            self.http.0.as_mut(),
            &mut *self.http.1,
            &mut *self.http.2,
            self.parent,
        );
        let report = match pump {
            Pump::Round => self.http.3.pump::<_, _, _, _, _, _, true>(
                self.connection,
                self.owner,
                &mut bindings,
                self.http.5,
                self.work,
                self.http.4,
                self.fault,
            ),
            Pump::Single => self.http.3.pump::<_, _, _, _, _, _, false>(
                self.connection,
                self.owner,
                &mut bindings,
                self.http.5,
                self.work,
                self.http.4,
                self.fault,
            ),
        };
        if report.turns == 0 {
            return Admission::Empty;
        }
        Admission::Item(Ok(if self.ready.task || report.completed != 0 {
            Outcome::Wake
        } else {
            Outcome::Idle
        }))
    }

    fn admission(&mut self) -> Admission<Result<Outcome, semantic::Error<A::Failure>>> {
        if !self.http.3.can_admit(self.connection) {
            return Admission::Empty;
        }
        if !self.has_budget() {
            return Admission::Exhausted;
        }
        let mut bindings = (
            self.http.0.as_mut(),
            &mut *self.http.1,
            &mut *self.http.2,
            self.parent,
        );
        self.http.3.admit(
            self.connection,
            self.owner,
            &mut bindings,
            self.http.5,
            self.http.4,
            self.fault,
        );
        Admission::Item(Ok(Outcome::Wake))
    }

    fn pump(&self) -> Pump {
        if self.ready.build || self.ready.task || self.ready.input {
            Pump::Round
        } else {
            Pump::Single
        }
    }

    fn guarded_pump(&mut self) -> Pump {
        if self.http.3.can_admit(self.connection) {
            Pump::Round
        } else {
            self.pump()
        }
    }

    fn has_budget(&self) -> bool {
        if self.work.remaining() != 0 {
            return true;
        }
        self.parent.wake();
        false
    }
}

const _: () = {
    assert!(core::mem::size_of::<Outcome>() == 1);
    assert!(core::mem::size_of::<Ready>() == 4 * core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Ready>() == core::mem::align_of::<bool>());
    assert!(
        core::mem::size_of::<Admission<Result<Outcome, Error>>>() == core::mem::size_of::<Error>()
    );
};
