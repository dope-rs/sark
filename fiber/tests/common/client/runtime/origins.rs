use std::time;

use dope::{
    core::{
        driver::{
            life::{creation::Attempt, domain::Teardown},
            schedule::clock,
            settings::{self, claim::Needs},
        },
        io,
    },
    core::{
        executor,
        executor::{Build as _, session},
        topology::lending,
    },
    manifold::timing,
};
use dope_test::{harness::GUARD, scope::Run};
use dynamic::channel;
use sark_client::{config, dynamic};

use crate::common::client::runtime::Failure;

type Handle<'app, 's, 'd> = dynamic::Handle<'app, 'd, dynamic::Connector<'s, 'd>>;

pub struct Plan {
    http: channel::Plan,
    layout: settings::Config,
}

impl Plan {
    pub fn new(
        config: config::Config,
        capacity: usize,
        timers: usize,
        origins: usize,
    ) -> Result<Self, channel::CreateError> {
        let plan = channel::Plan::new(config, capacity, timers, origins)?;
        let layout = Needs::from_tree(&plan)?.resolve::<timing::Balanced>()?;
        Ok(Self { http: plan, layout })
    }

    pub fn enter<C: executor::Build, R, Report: io::Report>(
        self,
        context: C,
        run: impl for<'app, 'life, 's, 'd> FnOnce(Scope<'app, 'life, 's, 'd, Report, C::Shutdown>) -> R,
        report: &mut Report,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Failure>
    where
        <C::Shutdown as executor::Startup>::Error: std::fmt::Debug,
    {
        let Self { http, layout } = self;
        let mut attempt = Attempt::new();
        let mut teardown = Teardown::default();
        let mut finish = session::Completion::new();
        let generation = match context.try_build(&mut attempt, layout) {
            Ok(generation) => generation,
            Err(cause) => terminal(&("client driver", cause.kind())),
        };
        Ok(super::finish(
            executor::enter(
                generation,
                &mut teardown,
                (),
                Run::new(|_, mut session| {
                    let port = http
                        .try_build(&mut session.driver())
                        .map_err(|error| lending::Error::Build(Failure::DynamicPort(error)))?;
                    let client = port
                        .try_bind(&mut session.driver())
                        .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                    let completed = match session.admit(None) {
                        Ok(session) => session.with_quiesce(client, GUARD, |mut app| {
                            let handle = app.root_client();
                            run(Scope { app, handle })
                        }),
                        Err(failed) => {
                            drop(client);
                            failed.complete()
                        }
                    };
                    completed.finish(&mut finish)
                }),
                report,
            ),
            terminal,
        ))
    }

    pub fn enter_at<R, Report: io::Report>(
        self,
        offset: time::Duration,
        run: impl for<'app, 'life, 's, 'd> FnOnce(Clock<'app, 'life, 's, 'd, Report>) -> R,
        report: &mut Report,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Failure> {
        let Self { http, layout } = self;
        let mut attempt = Attempt::new();
        let mut teardown = Teardown::default();
        let mut finish = session::Completion::new();
        let generation = match ().try_build(&mut attempt, layout) {
            Ok(generation) => generation,
            Err(cause) => terminal(&("client driver", cause.kind())),
        };
        Ok(super::finish(
            executor::enter(
                generation,
                &mut teardown,
                (),
                Run::new(|_, mut session| {
                    let port = http
                        .try_build(&mut session.driver())
                        .map_err(|error| lending::Error::Build(Failure::DynamicPort(error)))?;
                    let client = port
                        .try_bind(&mut session.driver())
                        .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                    let start = session
                        .driver()
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(offset)
                        .map_err(|error| lending::Error::Build(Failure::Clock(error)))?;
                    let completed = match session.admit(Some(start)) {
                        Ok(session) => session.with_at_for(client, GUARD, |mut app| {
                            let handle = app.root_client();
                            run(Clock { app, handle, start })
                        }),
                        Err(failed) => {
                            drop(client);
                            failed.complete()
                        }
                    };
                    completed.finish(&mut finish)
                }),
                report,
            ),
            terminal,
        ))
    }
}

/// Live on-demand HTTP client bound to one application lifetime.
pub struct Scope<'app, 'life: 'app, 's, 'd: 'life, Report: io::Report, Q = ()> {
    pub app: session::App<'app, 'life, 'd, dynamic::Connector<'s, 'd>, Report, Q>,
    pub handle: Handle<'app, 's, 'd>,
}

/// Logical-clock on-demand client bound to one application lifetime.
pub struct Clock<'app, 'life: 'app, 's, 'd: 'life, Report: io::Report> {
    pub app: session::Manual<'app, 'life, 'd, dynamic::Connector<'s, 'd>, Report>,
    pub handle: Handle<'app, 's, 'd>,
    pub start: clock::Deadline<'d>,
}
