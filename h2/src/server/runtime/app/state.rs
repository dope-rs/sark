use crate::{
    ServerRole,
    conn::{config, ingress::PrefacePhase, machine, machine::ops::Drain},
    server::{
        Plan,
        app::{Capacity, Spec},
        runtime::{Build, app::Carrier, output::End},
        task::timers,
    },
};
use dope::{core::driver::route::Identity, manifold::app::receive::limits::Budget};
use sark_core::manifold::schedule;
use sark_http::payload::compress::dynamic::hash;

pub struct State<'d, ID: Identity + 'd, A: Spec<'d, ID>, D: timers::Policy<'d>> {
    pub(in crate::server) carrier: Carrier<'d, ID, A>,
    pub(in crate::server) app: A::State,
    pub(in crate::server) deadlines: D::State,
}

impl<'d, ID: Identity + 'd, A: Spec<'d, ID>, D: timers::Policy<'d>> State<'d, ID, A, D> {
    pub(super) fn try_new(
        app: &A,
        plan: &Plan<Budget, A::Config, config::Validated<ServerRole>>,
        timers: &D,
        seed: hash::Seed,
        preface: PrefacePhase,
    ) -> Result<Self, Build<A::Build>> {
        let protocol = &plan.protocol;
        let domain = protocol.stream_count();
        let timer = timers.state(domain).map_err(Build::Deadlines)?;
        let carrier = machine::Connection::from_runtime(protocol, seed, preface)
            .map_err(Build::Connection)?;
        let capacity = Capacity::new(domain, protocol.data_events().raw());
        let app = app.state(capacity, &plan.config).map_err(Build::App)?;
        Ok(Self {
            carrier,
            app,
            deadlines: timer,
        })
    }

    pub(super) fn activity(app: &A::State, carrier: &Carrier<'d, ID, A>) -> schedule::Quiescence {
        if carrier.status().streams().active_len() == 0
            && matches!(A::activity(app), schedule::Quiescence::Quiet)
        {
            schedule::Quiescence::Quiet
        } else {
            schedule::Quiescence::Busy
        }
    }

    pub(super) fn settle(app: &A::State, carrier: &mut Carrier<'d, ID, A>) -> End {
        let phase = carrier.status().lifecycle();
        if phase.is_closing() {
            return End::Close;
        }
        if !phase.is_draining() {
            return End::Keep;
        }
        let activity = Self::activity(app, carrier);
        match carrier.control().finish(activity) {
            Drain::Complete => End::Close,
            Drain::Pending => End::Keep,
        }
    }
}
