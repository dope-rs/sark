use std::{cell::Cell, convert::Infallible, fmt, ops::ControlFlow, time::Duration};

use dope::{
    core::{
        client::provider,
        driver::route::KeyTag,
        executor::{self, session, task::time::sleep},
        io::socket::Listener,
        topology::lending,
    },
    manifold::{
        self,
        network::{
            listener::{self, conn},
            wire,
        },
        timing::interval::Interval,
    },
    runtime::random::HashState,
};
use dope_test::harness::signals::Progress;
use o3::base::cell::region::Token;
use sark_core::{
    deadline,
    life::{self, audit, mode::Observed},
};
use sark_fiber::{Config, Throughput, server::Build};
use sark_h1::server::run;
use sark_http::payload::response::status;

use crate::common::{
    client::Shutdown,
    h1::retained::NestedReq,
    route::keep::events::Recorded,
    server::{DATE_UPDATER_ID, HTTP_LISTENER_ID, MAX_CONNECTIONS, Plan},
};

pub struct State {
    pub challenge: Vec<u8>,
    pub admitted: Cell<bool>,
    pub invalid: Cell<bool>,
    pub sleep: Cell<Option<sleep::Error>>,
}

#[sark_fiber::request]
pub struct Challenge {
    #[header("x-proof-challenge", default = "missing")]
    pub challenge: storage::Shared,
}

#[sark_fiber::response(raw)]
pub struct Reply {
    pub status: status::Code,
    pub body: Vec<u8>,
}

#[sark_fiber::handler]
pub(crate) fn complete(request: Challenge, state: &State) -> Reply {
    state.admit(request.challenge);
    Reply {
        status: status::Code::OK,
        body: request.challenge.to_vec(),
    }
}

#[sark_fiber::handler]
pub(crate) async fn cancel(request: Challenge, state: &State, timer: Timer<'_>) -> Reply {
    state.admit(request.challenge.as_slice());
    match timer.sleep(Duration::from_secs(30)) {
        Ok(sleep) => sleep.await,
        Err(error) => state.sleep.set(Some(error)),
    }
    Reply {
        status: status::Code::OK,
        body: b"unexpected completion".to_vec(),
    }
}

#[sark_fiber::handler]
pub(crate) async fn invalid_json(_: NestedReq, state: &State) -> Reply {
    state.invalid.set(true);
    Reply {
        status: status::Code::INTERNAL_SERVER_ERROR,
        body: Vec::new(),
    }
}

sark_fiber::define_route! {
    pub(crate) Routes: State => {
        GET "/complete" => request(header) complete,
        GET "/cancel" => request(header) async(capacity = 1, body = discarded) cancel,
        POST "/invalid-json" => async(capacity = 1, body = json) invalid_json,
    }
}

impl State {
    fn admit(&self, bytes: &[u8]) {
        if bytes != self.challenge {
            self.invalid.set(true);
        }
        self.admitted.set(true);
    }

    pub fn run<C, O>(
        &self,
        plan: run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>,
        context: C,
        listener: Listener,
        probe: O,
    ) -> Result<(), String>
    where
        C: executor::Build,
        <C::Shutdown as executor::Startup>::Error: fmt::Debug,
        for<'d> O: life::Observer<conn::Id<'d, KeyTag<HTTP_LISTENER_ID>>, u64>,
    {
        let (plan, clock, layout) = plan
            .with_bound(listener)
            .prepare()
            .map_err(|cause| format!("prepare listener: {cause:?}"))?;
        let mut place = Default::default();
        let exec = context
            .try_build(layout, &mut place)
            .map_err(|cause| format!("driver creation: {:?}", cause.kind()))?;
        let mut reports = Plan::reports(layout);
        let _done = exec.observe(
            (),
            (probe, plan, clock),
            |(probe, plan, clock), _, session| {
                let outcome = Token::scope(|brand| {
                    let (install, deadline) = plan.into_install(wire::Identity);
                    let hash = HashState::new(session.driver(), listener::Domain::for_listener(0));
                    let prepared = install
                        .prepare(hash, session.driver())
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
                        .build(app, &watch, session.driver())
                        .map_err(manifold::BuildError::Create)?;
                    let date = Interval::<KeyTag<DATE_UPDATER_ID>>::every_second(session.driver())
                        .map_err(manifold::BuildError::Create)?;
                    let root = run::Root::new(listener, &clock, date);
                    let outcome =
                        session::OBSERVE.run_for(session, root, Duration::from_secs(2), |app| {
                            app.run(()).map(ControlFlow::Continue)
                        });
                    Ok(watch.finish(outcome))
                })
                .map_err(Build::<Infallible>::Listener)
                .map_err(lending::Error::Build)?;
                outcome.map_err(lending::Error::Run)
            },
            &mut reports,
            |report, result| {
                provider::Diagnostic::finish(report, result, |_, result| {
                    result.map_err(|failure| format!("server execution: {:?}", failure.cause))
                })
            },
        )?;
        Shutdown
            .try_observe(reports)
            .map_err(|cause| format!("native reclamation: {cause:?}"))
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
