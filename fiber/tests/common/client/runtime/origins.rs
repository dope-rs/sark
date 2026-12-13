use dope::core::dope_sys::io::reactor::event;
use std::{fmt::Debug, mem::MaybeUninit};

use dope::{
    core::{
        client::provider::Bind,
        driver::{
            route::{Identity, KeyTag},
            settings::{self, claim::Needs},
        },
        executor::{
            self,
            session::{self, PROPAGATE},
        },
        topology::lending,
    },
    manifold::timing,
};
use o3::base::cell::region::Seed;
use sark_client::{channel::dynamic, config};

use crate::common::client::runtime::{Failure, Handle};

type Root<'s, 'd> =
    <dynamic::Port<'d> as Bind<'d, Seed<'d, <KeyTag<0> as Identity>::Path>>>::Root<'s>;

pub struct Plan {
    http: dynamic::Plan,
    layout: settings::Config,
}

impl Plan {
    pub fn new(
        config: config::Config,
        capacity: usize,
        timers: usize,
        origins: usize,
    ) -> Result<Self, dynamic::CreateError> {
        let plan = dynamic::Plan::new(config, capacity, timers, origins)?;
        let layout = Needs::from_tree(&plan)?.resolve::<timing::Balanced>()?;
        Ok(Self { http: plan, layout })
    }

    pub fn enter<
        C: executor::Build,
        R: Debug,
        Report: event::Report<Event = crate::common::Reported>,
    >(
        self,
        context: C,
        run: impl for<'borrow, 'app, 'life, 's, 'd> FnOnce(
            Scope<'borrow, 'app, 'life, 's, 'd, Report, C::Shutdown>,
        ) -> R,
        report: &mut Report,
    ) -> Result<R, String>
    where
        <C::Shutdown as executor::Startup>::Error: Debug,
    {
        self.enter_at(context, (), |app, _| run(app), report)
    }

    pub fn enter_at<
        C: executor::Build,
        T: super::Start,
        R: Debug,
        Report: event::Report<Event = crate::common::Reported>,
    >(
        self,
        context: C,
        timing: T,
        run: impl for<'borrow, 'app, 'life, 's, 'd> FnOnce(
            Scope<'borrow, 'app, 'life, 's, 'd, Report, C::Shutdown>,
            T::Source<'d>,
        ) -> R,
        report: &mut Report,
    ) -> Result<R, String>
    where
        <C::Shutdown as executor::Startup>::Error: Debug,
    {
        let Self { http, layout } = self;
        super::completed(
            super::executor(context, layout, &mut Default::default())?.run(
                (),
                (),
                |(), _, session, (domain, inner): &mut (_, _), root| {
                    let (outer, routes) = root.split();
                    let key = routes.split().1.rank::<0>();
                    let mut place = MaybeUninit::uninit();
                    let port = http
                        .try_build(session.driver(), &mut place, outer, domain)
                        .map_err(|error| lending::Error::Build(Failure::DynamicPort(error)))?;
                    let client = port
                        .bind((key, inner), session.driver())
                        .map_err(|error| lending::Error::Build(Failure::Connector(error)))?;
                    let start = timing
                        .origin(session.driver_ref())
                        .map_err(lending::Error::Build)?;
                    PROPAGATE
                        .run(session, client, start, |app| {
                            let handle = app.root_client();
                            run(Scope { app, handle }, start)
                        })
                        .map_err(lending::Error::Run)
                },
                report,
            ),
        )
    }
}

/// Live on-demand HTTP client bound to one application lifetime.
pub struct Scope<
    'borrow,
    'app: 'borrow,
    'life: 'd,
    's: 'app,
    'd: 's,
    Report: event::Report<Event = crate::common::Reported>,
    Q = (),
> {
    pub app: &'borrow mut session::App<'app, 'life, 'd, Root<'s, 'd>, Report, Q>,
    pub handle: Handle<'app, 'd, <Root<'s, 'd> as lending::Root<'d>>::Provider>,
}
