use crate::server::app as semantic;
use o3::mem::quota::Admission;
mod guard;
pub(super) mod schedule;

use std::marker;

use dope::core::driver;
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::app;
use dope::manifold::network::listener::conn;
use dope::manifold::network::wire;
use sark_core::{
    decode::{self, request},
    manifold::{schedule::Egress, server::drain, task::app::Runtime},
};

use crate::{
    conn::Error,
    server::{
        runtime::{app::Fault, input},
        state::Transitions,
        task::{app::drive, *},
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

pub(super) enum Outcome {
    Idle,
    Wake,
    Account,
}

pub(super) struct Turn<'a, 'work, 'd, ID: Identity + 'd, R, Q, W, A, P>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    A: service::Select<'d, R>
        + semantic::Application<'d, crate::conn::event::Retirement, conn::Id<'d, ID>>,
{
    drive: drive::Drive<'a, 'd, ID, R, Q>,
    connection: &'a mut service::Connection<'d, A>,
    work: app::Work<'work, 'd>,
    driver: driver::Context<'a, 'd>,
    ready: Ready,
    service: &'a mut A,
    service_state: &'a mut service::State<'d, ID, A>,
    fault: &'a mut P,
    wire: marker::PhantomData<fn() -> W>,
}

impl<'a, 'work, 'd, ID: Identity + 'd, R, Q, W, A, P>
    Turn<'a, 'work, 'd, ID, R, Q, W, A, P>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    A: service::Select<'d, R>
        + semantic::Application<'d, crate::conn::event::Retirement, conn::Id<'d, ID>>,
    W: wire::Spec,
    Q: Transitions<conn::Id<'d, ID>>,
    P: Fault<'d, W, A::Failure, ID, Build<A::Build>>,
{
    pub(super) fn new(
        drive: drive::Drive<'a, 'd, ID, R, Q>,
        connection: &'a mut service::Connection<'d, A>,
        work: app::Work<'work, 'd>,
        driver: driver::Context<'a, 'd>,
        ready: Ready,
        service: &'a mut A,
        service_state: &'a mut service::State<'d, ID, A>,
        fault: &'a mut P,
    ) -> Self {
        Self {
            drive,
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
            self.drive.parent.wake();
            return Admission::Exhausted;
        }
        self.drive.build(self.connection);
        Admission::Item(Ok(Outcome::Wake))
    }

    fn task(&mut self) -> Admission<Result<Outcome, semantic::Error<A::Failure>>> {
        if !self.ready.task {
            return Admission::Empty;
        }
        if !self.has_budget() {
            return Admission::Exhausted;
        }
        let progress =
            self.drive
                .reborrow()
                .batch::<A, _>(self.connection, self.work, &mut self.driver, self.fault);
        if progress.is_exhausted() || self.connection.ingress().is_blocked() {
            self.drive.parent.wake();
        }
        Admission::Item(Ok(Outcome::Wake))
    }

    fn ingress(&mut self) -> Admission<Result<Outcome, semantic::Error<A::Failure>>>
    where
        <R::Head as request::Head<'d>>::Start: schedule::Schedule<'d, R>,
    {
        if !self.ready.input {
            return Admission::Empty;
        }
        if !self.has_budget() {
            return Admission::Exhausted;
        }
        let id = self.drive.conn;
        let turn = semantic::Turn::new(id, self.work, self.drive.parent, &mut self.driver);
        let result = input::Read {
            app: self.service,
            state: self.service_state,
            connection: self.connection,
            http: &mut self.drive,
            turn,
            egress: Egress::Unchanged,
            report: self.fault,
        }.resume::<W>();
        let outcome = match drain::Progress::error(result, self.drive.parent) {
            None => Ok(Outcome::Account),
            Some(semantic::Error::Connection(error))
                if error.is_pressure()
                    && self.connection.ingress().is_blocked()
                    && self.drive.can_resume(self.connection) =>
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
        let report = match pump {
            Pump::Round => self.drive.state.pump::<true, _, _, _, A>(
                self.connection,
                self.drive.router.as_mut(),
                self.drive.tasks,
                self.drive.index,
                self.drive.conn,
                self.drive.limits,
                Egress::Unchanged,
                self.work,
                self.drive.mode,
                self.fault,
            ),
            Pump::Single => self.drive.state.pump::<false, _, _, _, A>(
                self.connection,
                self.drive.router.as_mut(),
                self.drive.tasks,
                self.drive.index,
                self.drive.conn,
                self.drive.limits,
                Egress::Unchanged,
                self.work,
                self.drive.mode,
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

    fn admission(&mut self) -> Admission<Result<Outcome, semantic::Error<A::Failure>>>
    where
        R: decode::Guarded<'d>,
    {
        if !self.drive.state.can_admit(self.connection) {
            return Admission::Empty;
        }
        if !self.has_budget() {
            return Admission::Exhausted;
        }
        let result = self.drive.reborrow().admit_next(self.connection, self.fault);
        Admission::Item(
            result
                .map(|()| Outcome::Wake)
                .map_err(semantic::Error::Connection),
        )
    }

    fn pump(&self) -> Pump {
        if self.ready.build || self.ready.task || self.ready.input {
            Pump::Round
        } else {
            Pump::Single
        }
    }

    fn guarded_pump(&mut self) -> Pump {
        if self.drive.state.can_admit(self.connection) {
            Pump::Round
        } else {
            self.pump()
        }
    }

    fn has_budget(&self) -> bool {
        if self.work.remaining() != 0 {
            return true;
        }
        self.drive.parent.wake();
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
