use dope_fiber::task::time::sleep::TimerExt as _;
use std::{cell::Cell, convert::Infallible, mem::MaybeUninit, ops::ControlFlow, time::Duration};

use dope::core::driver::schedule::clock::timer::delay;
use dope::{
    core::{
        client::provider,
        driver::route::KeyTag,
        executor::{Build as _, session},
        io::socket::Listener,
        topology::lending,
    },
    manifold::{
        self,
        network::{listener, wire},
        timing::interval::Interval,
    },
    runtime::{process, random::HashState},
};
use dope_test::harness::signals::Progress;
use o3::base::cell::region::Seed;
use sark_core::http::payload::response::status;
use sark_core::{
    life::{self, audit, mode::Observed},
    manifold::deadline,
};
use sark_fiber::{Config, server::Build};
use sark_h1::server::run;

use crate::common::{
    Topology,
    client::Shutdown,
    h1::retained::NestedReq,
    route::keep::events::{Log, Recorded},
    server::{DATE_UPDATER_ID, MAX_CONNECTIONS, Plan},
    support::Reply,
};

#[derive(Default)]
pub struct State {
    pub challenge: Vec<u8>,
    pub admitted: Cell<bool>,
    pub invalid: Cell<bool>,
    pub sleep: Cell<Option<delay::Error>>,
}

#[sark_fiber::request]
pub struct Challenge {
    #[header("x-proof-challenge", default = "missing")]
    pub challenge: storage::Shared,
}

#[sark_fiber::handler]
pub(crate) fn complete(request: Challenge, state: &State) -> Reply {
    state.admit(request.challenge);
    Reply::ok(request.challenge.to_vec())
}

#[sark_fiber::handler]
pub(crate) async fn cancel(request: Challenge, state: &State, timer: Timer<'_>) -> Reply {
    state.admit(request.challenge.as_slice());
    match timer.sleep(Duration::from_secs(30)) {
        Ok(sleep) => sleep.await,
        Err(error) => state.sleep.set(Some(error)),
    }
    Reply::ok(b"unexpected completion".to_vec())
}

#[sark_fiber::handler]
pub(crate) async fn invalid_json(_: NestedReq, state: &State) -> Reply {
    state.invalid.set(true);
    Reply::new(status::Code::INTERNAL_SERVER_ERROR, Vec::new())
}

sark_fiber::define_route! {
    pub(crate) Routes: State => {
        GET "/complete" => request(header) complete,
        GET "/cancel" => request(header) async(capacity = 1, body = discarded) cancel,
        POST "/invalid-json" => async(capacity = 1, body = json) invalid_json,
        GET "/resident" => request(query) stream(capacity = 1) crate::common::route::keep::resident::reply,
    }
}

impl State {
    fn admit(&self, bytes: &[u8]) {
        if bytes != self.challenge {
            self.invalid.set(true);
        }
        self.admitted.set(true);
    }

    pub fn run<T: Recorded>(
        &self,
        plan: Topology,
        context: process::Shutdown<'_>,
        listener: Listener,
        events: &mut Vec<T>,
    ) -> Result<Vec<String>, String> {
        let audits = Cell::new(None);
        let faults = Cell::default();
        let probe = Log(Cell::from_mut(events), &audits, &faults);
        let (plan, clock, layout) = plan
            .with_bound(listener)
            .prepare()
            .map_err(|cause| format!("prepare listener: {cause:?}"))?;
        let mut place = Default::default();
        let exec = context
            .try_build(layout, &mut place)
            .map_err(|cause| format!("driver creation: {:?}", cause.kind()))?;
        let mut reports = Plan::reports(layout);
        let result = exec.run(
            (),
            (probe, plan, clock),
            |(probe, plan, clock), _, session, domains, seed| {
                let outcome = Seed::scope(&mut (), |scope, ()| {
                    let brand = scope.token();
                    let (install, deadline) = plan.into_install(wire::Identity);
                    let hash = HashState::new(session.driver(), listener::Domain::for_listener(0));
                    let prepared = install
                        .prepare(hash, session.driver(), seed.split().1.split().1.rank::<0>())
                        .map_err(manifold::BuildError::Create)?;
                    let binding = prepared.binding(session.driver().driver_ref());
                    let app = Routes::try_new(
                        brand,
                        self,
                        Config::new(MAX_CONNECTIONS),
                        Observed::new(probe),
                        binding,
                        deadline,
                        &clock,
                    )
                    .map_err(manifold::BuildError::Factory)?;
                    let watch = listener::Watch::new();
                    let listener = prepared
                        .build(app, &watch, session.driver(), domains)
                        .map_err(manifold::BuildError::Create)?;
                    let date = Interval::<KeyTag<DATE_UPDATER_ID>>::every_second(session.driver())
                        .map_err(manifold::BuildError::Create)?;
                    let root = run::Root::new(listener, &clock, date);
                    let outcome =
                        session::OBSERVE.run(session, root, Duration::from_secs(2), |app| {
                            app.run(()).map(ControlFlow::Continue)
                        });
                    Ok(watch.finish(outcome))
                })
                .map_err(Build::<Infallible>::Listener)
                .map_err(lending::Error::Build)?;
                outcome.map_err(lending::Error::Run)
            },
            &mut reports,
        );
        let _done = provider::Failure::resolve(result, &mut MaybeUninit::uninit())
            .map_err(|error| format!("server execution: {:?}", error.diagnostic().cause))?;
        Shutdown
            .try_observe(reports)
            .map_err(|cause| format!("native reclamation: {cause:?}"))?;
        assert!(!self.invalid.get());
        assert_eq!(self.sleep.get(), None);
        assert_eq!(audits.get(), None);
        Ok(faults.into_inner())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Opened,
    Established,
    Exchange,
    Admitted,
    Input,
    Pending,
    Deadline(deadline::Phase),
    Response,
    Completed,
    Cancelled,
    Rejected,
    Retired,
    Closed,
}

pub struct Count<'a> {
    pub events: &'a Cell<Vec<Step>>,
    pub step: Step,
}

impl Progress for Count<'_> {
    fn hits(&self) -> u32 {
        let events = self.events.take();
        let count = events.iter().filter(|step| **step == self.step).count() as u32;
        self.events.set(events);
        count
    }
}

impl Recorded for Step {
    fn select<C: Copy>(event: life::Event<C, u64>) -> Option<Self> {
        use sark_core::life::{Event, Outcome};
        Some(match event {
            Event::SessionOpened(_) => Step::Opened,
            Event::SessionEstablished(_) => Step::Established,
            Event::ExchangeOpened(_) => Step::Exchange,
            Event::HeadAdmitted(_) => Step::Admitted,
            Event::InputFinished(_) => Step::Input,
            Event::TaskPollPending(_) => Step::Pending,
            Event::ExchangeDeadlineExpired { phase, .. } => Step::Deadline(phase),
            Event::ResponseCommitted { .. } => Step::Response,
            Event::Terminal {
                outcome: Outcome::Completed,
                ..
            } => Step::Completed,
            Event::Terminal {
                outcome: Outcome::Cancelled,
                ..
            } => Step::Cancelled,
            Event::Terminal {
                outcome: Outcome::Rejected,
                ..
            } => Step::Rejected,
            Event::ExchangeRetired(_) => Step::Retired,
            Event::SessionClosed(_) => Step::Closed,
            _ => return None,
        })
    }

    fn has_debt(state: audit::Snapshot) -> bool {
        let slots = audit::Capability::TASK_COMPLETION_SLOTS;
        state.capabilities().contains(slots) && !state.is_zero(slots)
    }
}
