use crate::server::app::{self, Capacity, Spec};
use crate::server::runtime::app::Http;
use dope::{core::driver::route::Identity, manifold::network::listener::handler};
use o3::buffer::{resident, storage::Shared};

use sark_core::manifold::schedule;
use sark_http::field::metadata::section::rules;
use sark_http::payload::compress::dynamic::hash;

use crate::{
    ServerRole,
    conn::{config, event, ingress::PrefacePhase, machine},
    server::{
        runtime::{
            self,
            output::{self, End},
        },
        task::{self, timers},
    },
};

pub struct State<'d, ID: Identity, A, H: Http<'d, ID> = (), G = ()>
where
    A: Spec<'d, G>,
{
    pub(in crate::server) carrier: machine::Connection<
        'd, ServerRole, A::Fields, Shared<resident::State<'d>>, rules::RejectPush, H::Evidence,
    >,
    pub(in crate::server) http: H::State,
    pub(in crate::server) app: <A as Spec<'d, G>>::State,
}

impl<'d, ID: Identity, A, G> State<'d, ID, A, (), G>
where
    A: app::Spec<'d, G>,
{
    pub(super) fn try_new(
        app: &A,
        machine: &config::Validated<crate::ServerRole>,
        seed: hash::Seed,
        preface: PrefacePhase,
    ) -> Result<Self, runtime::Build<A::Build>> {
        let carrier = machine::Connection::from_runtime(machine, seed, preface)
            .map_err(runtime::Build::Connection)?;
        let capacity = Capacity::new(machine.stream_count(), machine.data_events().raw());
        let app = app.state(capacity).map_err(runtime::Build::App)?;
        Ok(Self {
            carrier,
            http: (),
            app,
        })
    }

    fn activity(&self) -> schedule::Quiescence {
        match (
            A::activity(&self.app),
            self.carrier.status().streams().active_len(),
        ) {
            (schedule::Quiescence::Quiet, 0) => schedule::Quiescence::Quiet,
            (schedule::Quiescence::Busy | schedule::Quiescence::Quiet, _) => {
                schedule::Quiescence::Busy
            }
        }
    }

    pub(super) fn begin_drain(&mut self) {
        let activity = self.activity();
        self.carrier.control().drain(activity);
    }
}

impl<'d, ID: Identity, A, G> output::State<'d> for State<'d, ID, A, (), G>
where
    A: app::Spec<'d, G>,
{
    type Fields = <A as Spec<'d, G>>::Fields;
    type Evidence = event::Ignore;

    fn protocol(&mut self) -> &mut machine::Connection<
        'd, ServerRole, A::Fields, Shared<resident::State<'d>>, rules::RejectPush, event::Ignore,
    > {
        &mut self.carrier
    }

    fn settle(&mut self) -> End {
        use machine::ops::Drain;

        if self.carrier.status().lifecycle().is_closing() {
            return End::Close;
        }
        if !self.carrier.status().lifecycle().is_goaway() {
            return End::Keep;
        }
        let activity = self.activity();
        match self.carrier.control().finish(activity) {
            Drain::Complete => End::Close,
            Drain::Pending => End::Keep,
        }
    }
}

impl<'d, ID, R, M, D, A, G> State<'d, ID, A, (R, M, D), G>
where
    ID: Identity + 'd,
    R: task::Worker<'d, ID>,
    D: timers::Policy<'d>,
    A: app::Select<'d, R, G>,
{
    pub(super) fn activity(&self, service: schedule::Quiescence) -> schedule::Quiescence {
        if self.http.task_index.is_empty()
            && self.http.book.requests.is_empty()
            && self.carrier.status().streams().active_len() == 0
            && matches!(service, schedule::Quiescence::Quiet)
        {
            schedule::Quiescence::Quiet
        } else {
            schedule::Quiescence::Busy
        }
    }

    pub(super) fn finish_drain(&mut self, service: schedule::Quiescence) -> handler::Drain {
        if self.carrier.status().lifecycle().is_draining() {
            let activity = self.activity(service);
            self.carrier.control().finish(activity);
        }
        match self.carrier.status().lifecycle().is_closing() {
            true => handler::Drain::Complete,
            false => handler::Drain::Pending,
        }
    }
}

impl<'d, ID, R, M, D, A, G> output::State<'d> for State<'d, ID, A, (R, M, D), G>
where
    ID: Identity + 'd,
    R: task::Worker<'d, ID>,
    D: timers::Policy<'d>,
    A: app::Select<'d, R, G>,
{
    type Fields = A::Fields;
    type Evidence = event::Retirement;

    fn protocol(&mut self) -> &mut machine::Connection<
        'd, ServerRole, A::Fields, Shared<resident::State<'d>>, rules::RejectPush, event::Retirement,
    > {
        &mut self.carrier
    }

    fn settle(&mut self) -> End {
        if self.carrier.status().lifecycle().is_closing() {
            End::Close
        } else {
            End::Keep
        }
    }
}
