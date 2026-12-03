use o3::{
    buffer::{resident, storage},
    depot::{array::Index, map::direct},
    mem::quota::{self, Admission},
};
use sark_http::field::metadata::section::rules;

use std::pin;

use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn;
use dope::manifold::network::wire;
use sark_core::{
    life,
    manifold::{schedule::Egress, server::drain},
};

use crate::{
    ServerRole,
    conn::{Error, event, machine},
    server::{
        self,
        app::{self, Fault},
        runtime::input,
        task::timers::Transitions,
        task::{self, Build, Worker, registry, works},
    },
    stream,
};

pub(in crate::server) struct Ready {
    pub(in crate::server) build: bool,
    pub(in crate::server) task: bool,
    pub(in crate::server) input: bool,
    pub(in crate::server) output: bool,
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

pub struct Turn<'a, 'work, 'd, ID: Identity + 'd, R, Q, A, P, G>
where
    R: task::raw::Cases<'d, ID>,
    A: app::Select<'d, R, G>,
{
    pub(in crate::server) http: (
        pin::Pin<&'a mut R>,
        &'a mut registry::Table,
        &'a mut direct::Table<stream::Key, R::Task>,
        &'a mut task::raw::Requests<'d, R, 9>,
        &'a mut Q,
        server::Config,
    ),
    pub(in crate::server) turn: app::Turn<'a, 'work, 'd, conn::Id<'d, ID>>,
    pub(in crate::server) connection: &'a mut machine::Connection<
        'd, ServerRole, A::Fields, storage::Shared<resident::State<'d>>, rules::RejectPush, event::Retirement,
    >,
    pub(in crate::server) ready: Ready,
    pub(in crate::server) service: &'a mut A,
    pub(in crate::server) state: &'a mut A::State,
    pub(in crate::server) fault: &'a mut P,
}

impl<'a, 'work, 'd, ID: Identity + 'd, R, Q, A, P, G> Turn<'a, 'work, 'd, ID, R, Q, A, P, G>
where
    R: task::raw::Cases<'d, ID>,
    A: app::Select<'d, R, G>,
    Q: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    P: app::Diagnostic<A::Failure, conn::Id<'d, ID>>,
{
    fn build(&mut self) -> Admission<Result<Outcome, app::Error<A::Failure>>> {
        if !self.ready.build {
            return Admission::Empty;
        }
        if self.turn.work().permit().is_none() {
            self.turn.wake().wake();
            return Admission::Exhausted;
        }
        let mut bindings = (
            self.http.0.as_mut(),
            &mut *self.http.1,
            &mut *self.http.2,
            self.turn.wake(),
        );
        self.http.3.lane::<_, _, _, _, _, _, 7>(
            self.connection,
            self.turn.owner(),
            &mut bindings,
            self.http.5,
            self.http.4,
            self.fault,
        );

        Admission::Item(Ok(Outcome::Wake))
    }

    fn task(&mut self) -> Admission<Result<Outcome, app::Error<A::Failure>>> {
        if !self.ready.task {
            return Admission::Empty;
        }
        if !self.has_budget() {
            return Admission::Exhausted;
        }
        let progress = self.http.3.batch::<_, _, A, G, _>(
            self.http.0.as_mut(),
            self.connection,
            self.http.1,
            self.http.2,
            self.http.4,
            self.http.5,
            &mut self.turn,
            self.fault,
        );
        if progress.is_exhausted() || self.connection.is_blocked() {
            self.turn.wake().wake();
        }
        Admission::Item(Ok(Outcome::Wake))
    }

    fn ingress<W: wire::Spec>(&mut self) -> Admission<Result<Outcome, app::Error<A::Failure>>> {
        if !self.ready.input {
            return Admission::Empty;
        }
        if !self.has_budget() {
            return Admission::Exhausted;
        }
        let id = self.turn.owner();
        let turn = app::Turn::new(id, self.turn.work(), self.turn.wake(), self.turn.driver());
        let result = input::Read::<A, event::Retirement, _, _, _, G> {
            connection: self.connection,
            http: &mut self.http,
            turn,
            egress: Egress::Unchanged,
            report: self.fault,
        }
        .resume::<W>(self.service, self.state);
        let outcome = match drain::Progress::error(result, self.turn.wake()) {
            None => Ok(Outcome::Account),
            Some(app::Error::Connection(error))
                if error.is_pressure()
                    && self.connection.is_blocked()
                    && (self.connection.queued() != 0
                        || <R::Work as Schedule<'d, ID, R>>::is_ready(
                            self.http.3,
                            self.connection,
                            self.http.5.max_outbound_bytes,
                        )) =>
            {
                Ok(Outcome::Wake)
            }
            Some(error) => Err(error),
        };
        Admission::Item(outcome)
    }

    fn egress(&mut self, pump: Pump) -> Admission<Result<Outcome, app::Error<A::Failure>>> {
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
            self.turn.wake(),
        );
        let report = match pump {
            Pump::Round => self.http.3.pump::<_, _, _, _, _, _, true>(
                self.connection,
                self.turn.owner(),
                &mut bindings,
                self.http.5,
                self.turn.work(),
                self.http.4,
                self.fault,
            ),
            Pump::Single => self.http.3.pump::<_, _, _, _, _, _, false>(
                self.connection,
                self.turn.owner(),
                &mut bindings,
                self.http.5,
                self.turn.work(),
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

    fn admission(&mut self) -> Admission<Result<Outcome, app::Error<A::Failure>>> {
        if !self
            .http
            .3
            .can_admit(self.connection, self.http.5.max_outbound_bytes)
        {
            return Admission::Empty;
        }
        if !self.has_budget() {
            return Admission::Exhausted;
        }
        let mut bindings = (
            self.http.0.as_mut(),
            &mut *self.http.1,
            &mut *self.http.2,
            self.turn.wake(),
        );
        self.http.3.lane::<_, _, _, _, _, _, 8>(
            self.connection,
            self.turn.owner(),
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
        if self
            .http
            .3
            .can_admit(self.connection, self.http.5.max_outbound_bytes)
        {
            Pump::Round
        } else {
            self.pump()
        }
    }

    fn has_budget(&self) -> bool {
        if self.turn.work().remaining() != 0 {
            return true;
        }
        self.turn.wake().wake();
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

pub trait Schedule<'d, ID: Identity + 'd, R: Worker<'d, ID>>: Default {
    fn admit<Q, W, A, P, G>(
        graph: &mut Self,
        turn: &mut Turn<'_, '_, 'd, ID, R, Q, A, P, G>,
    ) -> quota::Admission<Result<Outcome, app::Error<A::Failure>>>
    where
        R: task::raw::Cases<'d, ID>,
        Q: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        W: wire::Spec,
        A: app::Select<'d, R, G>,
        P: Fault<'d, W, A::Failure, ID, Build<A::Build>>;

    fn account(graph: &mut Self);

    fn has_local<F: rules::Policy>(
        state: &mut task::raw::Requests<'d, R, 9>,
        carrier: &mut machine::Connection<'d, ServerRole, F, storage::Shared<resident::State<'d>>>,
        limit: usize,
    ) -> bool;

    fn is_ready<F: rules::Policy>(
        state: &mut task::raw::Requests<'d, R, 9>,
        carrier: &mut machine::Connection<'d, ServerRole, F, storage::Shared<resident::State<'d>>>,
        limit: usize,
    ) -> bool {
        Self::has_local(state, carrier, limit)
            || carrier.has_event()
            || state.requests.has_runnable()
    }
}

impl<'d, ID: Identity + 'd, R: Worker<'d, ID>> Schedule<'d, ID, R> for works::PlainGraph {
    fn admit<Q, W, A, P, G>(
        graph: &mut Self,
        turn: &mut Turn<'_, '_, 'd, ID, R, Q, A, P, G>,
    ) -> quota::Admission<Result<Outcome, app::Error<A::Failure>>>
    where
        R: task::raw::Cases<'d, ID>,
        Q: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        W: wire::Spec,
        A: app::Select<'d, R, G>,
        P: Fault<'d, W, A::Failure, ID, Build<A::Build>>,
    {
        let mut scan = *graph;
        for _ in 0..works::PlainGraph::SLOTS {
            let admitted = match scan.take() {
                works::Plain::Build => turn.build(),
                works::Plain::Task => turn.task(),
                works::Plain::Ingress => turn.ingress::<W>(),
                works::Plain::Egress => {
                    let pump = turn.pump();
                    turn.egress(pump)
                }
            };
            match admitted {
                quota::Admission::Item(item) => {
                    *graph = scan;
                    return quota::Admission::Item(item);
                }
                quota::Admission::Empty => {}
                quota::Admission::Exhausted => return quota::Admission::Exhausted,
            }
        }
        quota::Admission::Empty
    }

    fn account(graph: &mut Self) {
        graph.account(works::Plain::Egress);
    }

    fn has_local<F: rules::Policy>(
        state: &mut task::raw::Requests<'d, R, 9>,
        _: &mut machine::Connection<'d, ServerRole, F, storage::Shared<resident::State<'d>>>,
        _: usize,
    ) -> bool {
        !state.requests.is_vacant(Index::<9>::at::<7>())
    }
}

impl<'d, ID: Identity + 'd, R: Worker<'d, ID>> Schedule<'d, ID, R> for works::GuardedGraph {
    fn admit<Q, W, A, P, G>(
        graph: &mut Self,
        turn: &mut Turn<'_, '_, 'd, ID, R, Q, A, P, G>,
    ) -> quota::Admission<Result<Outcome, app::Error<A::Failure>>>
    where
        R: task::raw::Cases<'d, ID>,
        Q: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
        W: wire::Spec,
        A: app::Select<'d, R, G>,
        P: Fault<'d, W, A::Failure, ID, Build<A::Build>>,
    {
        let mut scan = *graph;
        for _ in 0..works::GuardedGraph::SLOTS {
            let admitted = match scan.take() {
                works::Guarded::Admission => turn.admission(),
                works::Guarded::Build => turn.build(),
                works::Guarded::Task => turn.task(),
                works::Guarded::Ingress => turn.ingress::<W>(),
                works::Guarded::Egress => {
                    let pump = turn.guarded_pump();
                    turn.egress(pump)
                }
            };
            match admitted {
                quota::Admission::Item(item) => {
                    *graph = scan;
                    return quota::Admission::Item(item);
                }
                quota::Admission::Empty => {}
                quota::Admission::Exhausted => return quota::Admission::Exhausted,
            }
        }
        quota::Admission::Empty
    }

    fn account(graph: &mut Self) {
        graph.account(works::Guarded::Egress);
    }

    fn has_local<F: rules::Policy>(
        state: &mut task::raw::Requests<'d, R, 9>,
        carrier: &mut machine::Connection<'d, ServerRole, F, storage::Shared<resident::State<'d>>>,
        limit: usize,
    ) -> bool {
        state.can_admit(carrier, limit) || !state.requests.is_vacant(Index::<9>::at::<7>())
    }
}
