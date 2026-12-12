use crate::block;
use crate::{
    conn::{config, ingress::PrefacePhase, machine::ops::Drain},
    server::{
        Plan,
        app::{self, Capacity},
        runtime::{Build, app::Carrier, output::End},
        task::timers,
    },
};
use dope::{
    core::driver::route::Identity,
    manifold::{app::receive::limits::Budget, network::conn::Stated},
};
use o3::buffer::resident;
use sark_core::manifold::schedule;
use sark_http::payload::compress::dynamic::hash;

pub struct State<'d, ID: Identity + 'd, A: app::Spec<'d, ID>, D: timers::Policy<'d>> {
    pub(in crate::server) carrier: Carrier<'d, ID, A>,
    pub(in crate::server) app: A::State,
    pub(in crate::server) deadlines: D::State,
}

impl<'d, ID: Identity + 'd, A: app::Spec<'d, ID>, D: timers::Policy<'d>> State<'d, ID, A, D> {
    pub(super) fn try_new(
        app: &A,
        plan: &Plan<Budget, A::Config, config::Validated<block::Plan>>,
        timers: &D,
        seed: hash::Seed,
        preface: PrefacePhase,
        budget: resident::Budget<'d, ID::Path>,
    ) -> Result<Self, Build<A::Build>> {
        let protocol = &plan.protocol;
        let domain = protocol.stream_count();
        let timer = timers.state(domain.capacity()).map_err(Build::Deadlines)?;
        let carrier = protocol
            .build(seed, preface)
            .map_err(Build::Connection)?
            .bound(budget);
        let capacity = Capacity::new(domain, protocol.data_events().raw());
        let app = app.state(capacity, &plan.config).map_err(Build::App)?;
        Ok(Self {
            carrier,
            app,
            deadlines: timer,
        })
    }

    pub(super) fn activity(app: &A::State, carrier: &Carrier<'d, ID, A>) -> schedule::Quiescence {
        if carrier.state().streams().active_len() == 0
            && matches!(A::activity(app), schedule::Quiescence::Quiet)
        {
            schedule::Quiescence::Quiet
        } else {
            schedule::Quiescence::Busy
        }
    }

    pub(super) fn settle(app: &A::State, carrier: &mut Carrier<'d, ID, A>) -> End {
        let phase = carrier.state().lifecycle();
        if phase.is_closing() {
            return End::Closing;
        }
        if !phase.is_draining() {
            return End::Keep;
        }
        let activity = Self::activity(app, carrier);
        match Drain::finish(carrier.egress(), activity) {
            Drain::Complete => End::Close(Stated::Drain),
            Drain::Pending => End::Keep,
        }
    }
}
