use std::{convert::Infallible, time::Duration};

use dope::core::dope_sys::io::reactor::event::Report;
use o3::base::num::Epoch;

use dope::{
    core::{
        client::{Bound, Context, Provider},
        driver::{
            self,
            life::Core,
            route::{self, KeyTag, indices::SlotIndex},
        },
        executor::{
            drive::{self, clock},
            session::{PROPAGATE, Session},
        },
        topology::lending,
    },
    manifold::{
        BuildError,
        app::creation,
        network::{conn::pool::change, listener, wire},
        timing::interval,
    },
    runtime::{process::Shutdown, random::HashState},
};
use sark_core::life::mode::Disabled;
use sark_fiber::{Config, Throughput};
use sark_h1::server::{
    listener::{bind, failure},
    run,
};
use sark_http::field::date;

use crate::common::{
    Reported,
    server::{self, DATE_UPDATER_ID, HTTP_LISTENER_ID, MAX_CONNECTIONS},
    support::Routes,
};

type ID = KeyTag<2>;
type Listener = KeyTag<HTTP_LISTENER_ID>;
type Date = KeyTag<DATE_UPDATER_ID>;

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
pub struct Tick<'d> {
    #[pin]
    #[app]
    pub interval: interval::Interval<'d, ID>,
    #[dispatcher(state)]
    pub target: route::Target<'d, ID>,
}

// SAFETY: Tick forwards shutdown and quiescence to its sole pinned interval.
// Its Target is an identity-only Copy value; clients own no native work.
// The interval's Resume proof covers timer retirement and subsequent release.
unsafe impl<'d> lending::raw::Resume<'d> for Tick<'d> {}

impl<'d> Provider<'d> for Tick<'d> {
    type Client<'app>
        = Bound<'app, 'd, Self, route::Target<'d, ID>>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (provider, bound) = context.into_parts();
        bound.bind(provider.get_ref().target)
    }
}

impl<'d> Tick<'d> {
    pub fn try_new(driver: &mut driver::Local<'d>) -> Result<Self, creation::Error> {
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL);
        Ok(Self {
            interval: interval::Interval::<ID>::every_second(driver)?,
            target,
        })
    }

    pub fn try_serve<'w, 's, W, P>(
        self,
        plan: run::Plan<Listener, Date, Throughput>,
        wire: P,
        state: &server::State<'s>,
        clock: &date::Clock,
        core: &mut Core<'_, 'd, Shutdown<'_>, impl Report<Event = Reported>>,
    ) -> Result<(), BuildError<bind::Error>>
    where
        'd: 'w,
        W: wire::Spec + 'd,
        P: change::Prepare<'w, 'd, Listener, W>,
        server::State<'s>: failure::Policy<W>,
    {
        let (install, deadline) = plan.into_install::<W, _>(wire);
        let hash = HashState::new(
            core.driver(),
            listener::Domain::for_listener(HTTP_LISTENER_ID),
        );
        let prepared = install
            .prepare(hash, core.driver())
            .map_err(BuildError::Create)?;
        let binding = prepared.binding(core.driver().driver_ref());
        let app = Routes::try_new(
            state,
            Config::new(MAX_CONNECTIONS),
            Disabled,
            binding,
            deadline,
            clock,
        )
        .map_err(BuildError::Factory)?;
        let watch = listener::Watch::new();
        let listener = prepared
            .build(app, &watch, core.driver())
            .map_err(BuildError::Create)?;
        let date =
            interval::Interval::<Date>::every_second(core.driver()).map_err(BuildError::Create)?;
        let app = run::Root::new(listener, clock, date);
        let target = self.target;
        let (result, matched) = PROPAGATE.lend(core, self, |core, head| {
            let matched = *head.root_client() == target;
            let done = match Session::admit(core, head, None) {
                Ok(session) => session
                    .with_app::<clock::Bound<clock::Span>, _, Infallible, _, drive::Error>(
                        app,
                        Duration::from_secs(2),
                        |app| app.run(()).map(|_| ()),
                    ),
                Err(failed) => failed,
            };
            (done, matched)
        });
        assert!(matched, "client must retain the installed interval route");
        std::assert_matches!(result, Ok(Ok(())));
        assert!(watch.error().is_none(), "listener accept");
        Ok(())
    }
}
