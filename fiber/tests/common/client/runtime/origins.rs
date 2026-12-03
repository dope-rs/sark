use dope::core::dope_sys::io::reactor::event;
use std::time;

use dope::{
    core::{
        client::provider,
        driver::{
            route::KeyTag,
            schedule::clock,
            settings::{self, claim::Needs},
        },
        executor::{
            self, Build as _,
            session::{self, Session},
        },
        topology::lending,
    },
    manifold::timing,
};
use dope_test::harness::GUARD;
use dynamic::channel;
use sark_client::{config, dynamic, session::Connector};

use crate::common::client::runtime::{Error, Failure};

type Handle<'app, 's, 'd> = dynamic::Handle<'app, 'd, Connector<'s, KeyTag<0>, channel::Port<'d>>>;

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

    pub fn enter<
        C: executor::Build,
        R,
        E,
        Report: event::Report<Event = crate::common::Reported>,
    >(
        self,
        context: C,
        run: impl for<'borrow, 'app, 'life, 's, 'd> FnOnce(
            Scope<'borrow, 'app, 'life, 's, 'd, Report, C::Shutdown>,
        ) -> Result<R, E>,
        report: &mut Report,
    ) -> Result<R, provider::Error<(), Failure, R, E, C::Shutdown>> {
        let Self { http, layout } = self;
        let exec = context
            .try_build(layout)
            .map_err(|cause| provider::Error::Create {
                operation: (),
                cause,
            })?;
        provider::Error::completed(exec.run(
            (),
            (),
            |(), _, session| {
                let port = http
                    .try_build(&mut session.driver())
                    .map_err(|error| lending::Error::Build(Failure::DynamicPort(error)))?;
                let client = port
                    .try_bind(&mut session.driver())
                    .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                Session::run_for(session, client, GUARD, |app| {
                    let handle = app.root_client();
                    run(Scope { app, handle })
                })
                .map_err(lending::Error::Run)
            },
            report,
        ))
    }

    pub fn enter_at<R, E, Report: event::Report<Event = crate::common::Reported>>(
        self,
        offset: time::Duration,
        run: impl for<'borrow, 'app, 'life, 's, 'd> FnOnce(
            Clock<'borrow, 'app, 'life, 's, 'd, Report>,
        ) -> Result<R, E>,
        report: &mut Report,
    ) -> Result<R, Error<R, E>> {
        let Self { http, layout } = self;
        let exec =
            ().try_build(layout)
                .map_err(|cause| provider::Error::Create {
                    operation: (),
                    cause,
                })?;
        provider::Error::completed(exec.run(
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
                Session::run_at(session, client, start, GUARD, |app| {
                    let handle = app.root_client();
                    run(Clock { app, handle, start })
                })
                .map_err(lending::Error::Run)
            },
            report,
        ))
    }
}

/// Live on-demand HTTP client bound to one application lifetime.
pub struct Scope<
    'borrow,
    'app: 'borrow,
    'life: 'd,
    's,
    'd: 'app,
    Report: event::Report<Event = crate::common::Reported>,
    Q = (),
> {
    pub app: &'borrow mut session::App<'app, 'life, 'd, dynamic::Connector<'s, 'd>, Report, Q>,
    pub handle: Handle<'app, 's, 'd>,
}

/// Logical-clock on-demand client bound to one application lifetime.
pub struct Clock<
    'borrow,
    'app: 'borrow,
    'life: 'd,
    's,
    'd: 'app,
    Report: event::Report<Event = crate::common::Reported>,
> {
    pub app: &'borrow mut session::App<'app, 'life, 'd, dynamic::Connector<'s, 'd>, Report>,
    pub handle: Handle<'app, 's, 'd>,
    pub start: clock::Deadline<'d>,
}
