use std::{cell::Cell, convert::Infallible, fmt, ops::ControlFlow, time::Duration};

use dope::core::executor::{session::Session, task::time::sleep};
use dope::{
    core::{
        client::provider,
        driver::route::{FrameworkTag, Identity, KeyTag, Tag, kind},
        executor,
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
use dope_test::{
    harness::{observe::VecCellExt as _, signals::Progress},
    reclaim::Reports,
};
use o3::base::cell::region::Token;
use sark_core::{
    deadline,
    life::{self, audit, mode::Observed},
};
use sark_fiber::{Config, Throughput, server::Build};
use sark_h1::server::{date, run};
use sark_http::payload::response::status;

use crate::common::{
    client::Shutdown,
    h1::retained::NestedReq,
    server::{DATE_UPDATER_ID, HTTP_LISTENER_ID, MAX_CONNECTIONS},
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
    if request.challenge != state.challenge {
        state.invalid.set(true);
    }
    state.admitted.set(true);
    Reply {
        status: status::Code::OK,
        body: request.challenge.to_vec(),
    }
}

#[sark_fiber::handler]
pub(crate) async fn cancel(request: Challenge, state: &State, timer: Timer<'_>) -> Reply {
    if request.challenge.as_slice() != state.challenge {
        state.invalid.set(true);
    }
    state.admitted.set(true);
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
    pub fn try_run<C, O>(
        &self,
        plan: run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>,
        context: C,
        listener: Listener,
        probe: O,
    ) -> Result<
        executor::Requested<C::Shutdown>,
        provider::Error<
            (
                O,
                run::Plan<KeyTag<HTTP_LISTENER_ID>, KeyTag<DATE_UPDATER_ID>, Throughput>,
                date::Clock,
            ),
            Build<Infallible>,
            executor::Requested<C::Shutdown>,
            listener::ExecutionError,
            C::Shutdown,
        >,
    >
    where
        C: executor::Build,
        for<'d> O: life::Observer<conn::Id<'d, KeyTag<HTTP_LISTENER_ID>>, u64>,
    {
        let (plan, clock, layout) = plan
            .with_bound(listener)
            .prepare()
            .map_err(|cause| provider::Error::build(Build::Prepare(cause)))?;
        let exec = match context.try_build(layout) {
            Ok(exec) => exec,
            Err(cause) => {
                return Err(provider::Error::Create {
                    operation: (probe, plan, clock),
                    cause,
                });
            }
        };
        let mut reports = Reports::new(layout, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let result = provider::Error::completed(exec.run(
            (),
            (probe, plan, clock),
            |(probe, plan, clock), _, session| {
                Token::scope(|brand| {
                    let (install, deadline) = plan.into_install(wire::Identity);
                    let hash = HashState::new(&session.driver(), listener::Domain::for_listener(0));
                    let prepared = install
                        .prepare(hash, &mut session.driver())
                        .map_err(manifold::BuildError::Create)
                        .map_err(Build::Listener)
                        .map_err(lending::Error::Build)?;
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
                    .map_err(manifold::BuildError::Factory)
                    .map_err(Build::Listener)
                    .map_err(lending::Error::Build)?;
                    let watch = listener::Watch::new();
                    let listener = prepared
                        .build(app, &watch, &mut session.driver())
                        .map_err(manifold::BuildError::Create)
                        .map_err(Build::Listener)
                        .map_err(lending::Error::Build)?;
                    let date =
                        Interval::<KeyTag<DATE_UPDATER_ID>>::every_second(&mut session.driver())
                            .map_err(manifold::BuildError::Create)
                            .map_err(Build::Listener)
                            .map_err(lending::Error::Build)?;
                    let root = run::Root::new(listener, &clock, date);
                    let outcome = Session::run_for(session, root, Duration::from_secs(2), |app| {
                        app.run(()).map(ControlFlow::Continue)
                    });
                    watch.finish(outcome).map_err(lending::Error::Run)
                })
            },
            &mut reports,
        ))?;
        std::assert_matches!(Shutdown.try_observe(reports), Ok(()), "native reclamation");
        Ok(result)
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

#[derive(Clone, Copy)]
pub struct Probe<'a, D>(
    pub &'a Cell<Vec<Step>>,
    pub &'a Cell<Option<audit::Snapshot>>,
    pub D,
);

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

impl<'d, ID: Identity, D: Fn(&dyn fmt::Debug)> life::Observer<conn::Id<'d, ID>, u64>
    for Probe<'_, D>
{
    fn observe(&mut self, event: life::Event<conn::Id<'d, ID>, u64>) {
        use sark_core::life::{Event, Outcome};
        let step = match event {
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
            _ => return,
        };
        self.0.push(step);
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        (self.2)(cause);
    }

    fn audit(&mut self, _: conn::Id<'d, ID>, state: audit::Snapshot) {
        use sark_core::life::audit::Capability;
        if state
            .capabilities()
            .contains(Capability::TASK_COMPLETION_SLOTS)
            && !state.is_zero(Capability::TASK_COMPLETION_SLOTS)
            && self.1.get().is_none()
        {
            self.1.set(Some(state));
        }
    }
}
