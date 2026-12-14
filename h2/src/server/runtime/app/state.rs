use crate::block;
use crate::{
    Key,
    conn::{Error, config, ingress::PrefacePhase, machine::ops::Drain},
    server::{
        Plan,
        app::{self, Capacity},
        runtime::{Build, app::Carrier, output::End},
        task::timers,
    },
};
use dope::{
    core::driver::route::Identity,
    manifold::{
        app::receive::limits::Budget,
        network::{
            conn::{Cause, Stated},
            listener::conn::Id,
        },
    },
};
use o3::buffer::resident;
use sark_core::{
    http::payload::compress::dynamic::hash,
    life::{
        Mode,
        session::report::{Close, Event, Sink},
    },
    manifold::{
        deadline::control::{self, State as _},
        schedule,
    },
};
use std::{convert::Infallible, pin::Pin};

pub struct State<
    'd,
    ID: Identity + 'd,
    A: app::Spec<'d, ID>,
    D: control::Policy<'d, Key, timers::Critical<'d>>,
> {
    pub(in crate::server) carrier: Carrier<'d, ID, A>,
    pub(in crate::server) app: A::State,
    pub(in crate::server) deadlines: D::State,
}

impl<'d, ID: Identity + 'd, A: app::Spec<'d, ID>, D: control::Policy<'d, Key, timers::Critical<'d>>>
    State<'d, ID, A, D>
{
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
        let timer = timers
            .try_state(domain.capacity())
            .map_err(Build::Deadlines)?;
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

    pub(super) fn close(
        &mut self,
        app: Pin<&mut A>,
        id: Id<'d, ID>,
        reason: Cause,
        mode: &mut impl Mode<Id<'d, ID>, Key>,
        sink: Option<&mut impl Sink<Id<'d, ID>, Key, Error>>,
    ) {
        let Some(sink) = sink else {
            return app.closing(&mut self.app, &mut self.carrier, id, mode, None);
        };
        let mut report = Close {
            reason,
            exchanges: 0,
            credit: 0,
            owners: Default::default(),
        };
        app.closing(
            &mut self.app,
            &mut self.carrier,
            id,
            mode,
            Some(&mut report),
        );
        report.owners = self.carrier.protocol().staged();
        sink.report::<Infallible>(Event::Closed(id, report));
    }

    fn activity(
        app: &A::State,
        carrier: &Carrier<'d, ID, A>,
        egress: schedule::Egress,
    ) -> schedule::Quiescence {
        if carrier.state().streams().active_len() != 0
            || (egress == schedule::Egress::Released
                && (carrier.has_event()
                    || carrier.is_blocked()
                    || carrier.protocol().has_output()
                    || carrier.state().lifecycle().is_draining()))
        {
            return schedule::Quiescence::Busy;
        }
        A::activity(app, egress)
    }

    pub(super) fn is_busy(&self) -> bool {
        Self::activity(&self.app, &self.carrier, schedule::Egress::Released)
            == schedule::Quiescence::Busy
            || (D::State::ENABLED && self.deadlines.deadline().is_some())
    }

    pub(super) fn begin(&mut self) -> Drain {
        let activity = Self::activity(&self.app, &self.carrier, schedule::Egress::Unchanged);
        Drain::begin(self.carrier.egress(), activity)
    }

    pub(super) fn settle(app: &A::State, carrier: &mut Carrier<'d, ID, A>) -> Option<End> {
        let phase = carrier.state().lifecycle();
        if !phase.is_goaway() {
            return (A::ARM_AFTER_FLUSH || carrier.protocol().has_output()).then_some(End::Keep);
        }
        Some(if phase.is_closing() {
            End::Closing
        } else {
            Self::finish(app, carrier)
        })
    }

    pub(super) fn finish(app: &A::State, carrier: &mut Carrier<'d, ID, A>) -> End {
        let activity = Self::activity(app, carrier, schedule::Egress::Unchanged);
        match Drain::finish(carrier.egress(), activity) {
            Drain::Complete => End::Close(Stated::Drain),
            Drain::Pending => End::Keep,
        }
    }
}
