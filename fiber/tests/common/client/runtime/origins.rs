use std::time;

use dope::{
    core::{
        driver::{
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
use dope_test::harness::GUARD;
use dynamic::channel;
use sark_client::{config, dynamic};

use crate::common::client::runtime::Failure;

type Handle<'app, 's, 'd> = dynamic::Handle<
    'app,
    'd,
    sark_client::session::Connector<'s, dope::core::driver::route::KeyTag<0>, channel::Port<'d>>,
>;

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
        run: impl for<'borrow, 'app, 'life, 's, 'd> FnOnce(
            Scope<'borrow, 'app, 'life, 's, 'd, Report, C::Shutdown>,
        ) -> R,
        report: &mut Report,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Failure>
    where
        <C::Shutdown as executor::Startup>::Error: std::fmt::Debug,
    {
        let Self { http, layout } = self;
        let generation = match context.try_build(layout) {
            Ok(generation) => generation,
            Err(cause) => terminal(&("client driver", cause.kind())),
        };
        Ok(super::finish(
            generation.run(
                (),
                (),
                |(), _, session| {
                    let port = http
                        .try_build(&mut session.driver())
                        .map_err(|error| lending::Error::Build(Failure::DynamicPort(error)))?;
                    let client = port
                        .try_bind(&mut session.driver())
                        .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                    session
                        .with_quiesce(client, GUARD, |app| {
                            let handle = app.root_client();
                            run(Scope { app, handle })
                        })
                        .map_err(lending::Error::Run)
                },
                report,
            ),
            terminal,
        ))
    }

    pub fn enter_at<R, Report: io::Report>(
        self,
        offset: time::Duration,
        run: impl for<'borrow, 'app, 'life, 's, 'd> FnOnce(
            Clock<'borrow, 'app, 'life, 's, 'd, Report>,
        ) -> R,
        report: &mut Report,
        terminal: fn(&dyn std::fmt::Debug) -> !,
    ) -> Result<R, Failure> {
        let Self { http, layout } = self;
        let generation = match ().try_build(layout) {
            Ok(generation) => generation,
            Err(cause) => terminal(&("client driver", cause.kind())),
        };
        Ok(super::finish(
            generation.run(
                (),
                (),
                |(), _, session| {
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
                    session
                        .with_at_for(client, start, GUARD, |app| {
                            let handle = app.root_client();
                            run(Clock { app, handle, start })
                        })
                        .map_err(lending::Error::Run)
                },
                report,
            ),
            terminal,
        ))
    }
}

/// Live on-demand HTTP client bound to one application lifetime.
pub struct Scope<'borrow, 'app: 'borrow, 'life: 'd, 's, 'd: 'app, Report: io::Report, Q = ()> {
    pub app: &'borrow mut session::App<'app, 'life, 'd, dynamic::Connector<'s, 'd>, Report, Q>,
    pub handle: Handle<'app, 's, 'd>,
}

/// Logical-clock on-demand client bound to one application lifetime.
pub struct Clock<'borrow, 'app: 'borrow, 'life: 'd, 's, 'd: 'app, Report: io::Report> {
    pub app: &'borrow mut session::App<'app, 'life, 'd, dynamic::Connector<'s, 'd>, Report>,
    pub handle: Handle<'app, 's, 'd>,
    pub start: clock::Deadline<'d>,
}
