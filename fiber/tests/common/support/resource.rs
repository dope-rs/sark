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

pub struct Guard<'app, 'd: 'app>(Bound<'app, 'd, Tick<'d>, route::Target<'d, ID>>);

impl<'d> Provider<'d> for Tick<'d> {
    type Client<'app>
        = Guard<'app, 'd>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (provider, bound) = context.into_parts();
        Guard(bound.bind(provider.get_ref().target))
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

    pub fn serve<Q: executor::Startup>(
        self,
        app: impl executor::raw::App<'d>,
        core: &mut Core<'_, 'd, Q, impl Report<Event = crate::common::Reported>>,
    ) -> (
        Result<
            Result<(), drive::Error>,
            lending::Error<Infallible, Result<(), drive::Error>, Q::Error>,
        >,
        bool,
    ) {
        let target = self.target;
        Session::lend(core, self, |core, head| {
            let guard = head.root_client();
            let matched = *guard.0 == target;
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
        })
    }
}
