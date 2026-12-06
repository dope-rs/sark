use std::{convert::Infallible, time::Duration};
use {dope::core::dope_sys::io::reactor::event::Report, o3::base::num::Epoch};

use dope::{
    core::{
        client::{Bound, Context, Provider},
        driver::{
            self,
            life::Core,
            route::{self, KeyTag, indices::SlotIndex},
        },
        executor::{
            self,
            drive::{self, clock},
            session::Session,
        },
        topology::lending,
    },
    manifold::{app::creation, timing::interval},
    runtime::process::Shutdown,
};
type ID = KeyTag<2>;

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

    pub fn serve(
        self,
        app: impl executor::raw::App<'d>,
        core: &mut Core<'_, 'd, Shutdown<'_>, impl Report<Event = crate::common::Reported>>,
    ) {
        let target = self.target;
        let (result, matched) = Session::lend(core, self, |core, head| {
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
        result
            .expect("provider session")
            .expect("HTTP listener drive");
    }
}
