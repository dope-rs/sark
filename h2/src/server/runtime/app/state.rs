use crate::server::app::{self, Capacity, Spec};
use dope::{core::driver::route::Identity, manifold::network::listener::conn::Id};
use super::Http;

use sark_core::manifold::schedule;
use sark_http::payload::compress::dynamic::hash;

use crate::{
    conn::{config, event, ingress::PrefacePhase, machine},
    server::runtime::{
        self, Connection,
        output::{self, flush::End},
    },
};

pub struct State<'d, ID: Identity, A, H: Http<'d, ID> = ()>
where
    A: app::Application<'d, H::Evidence, Id<'d, ID>>,
{
    pub(in crate::server) carrier: Connection<'d, A, H::Evidence>,
    pub(in crate::server) http: H::State,
    pub(in crate::server) app: <A as app::Application<'d, H::Evidence, Id<'d, ID>>>::State,
}

impl<'d, ID: Identity, A> State<'d, ID, A>
where
    A: app::Application<'d, crate::conn::event::Ignore, Id<'d, ID>>,
{
    pub(super) fn try_new(
        app: &A,
        machine: &config::Validated<crate::ServerRole>,
        seed: hash::Seed,
        preface: PrefacePhase,
    ) -> Result<Self, runtime::Build<A::Build>> {
        let carrier = Connection::<'d, A>::from_runtime_seed(machine, seed, preface)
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
        match (A::activity(&self.app), self.carrier.status().active_len()) {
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

impl<'d, ID: Identity, A> output::State<'d> for State<'d, ID, A>
where
    A: app::Application<'d, crate::conn::event::Ignore, Id<'d, ID>>,
{
    type Fields = <A as Spec<'d>>::Fields;
    type Evidence = event::Ignore;

    fn protocol(&mut self) -> &mut Connection<'d, A> {
        &mut self.carrier
    }

    fn settle(&mut self) -> End {
        use machine::ops::Drain;

        if self.carrier.status().is_closing() {
            return End::Close;
        }
        if !self.carrier.status().is_goaway() {
            return End::Keep;
        }
        let activity = self.activity();
        match self.carrier.control().finish(activity) {
            Drain::Complete => End::Close,
            Drain::Pending => End::Keep,
        }
    }
}
