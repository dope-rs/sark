use std::time::Duration;

use dope::{
    core::driver::{self, route, route::{KeyTag, indices::SlotIndex}},
    manifold::{app::{creation, dispatch}, timing::interval},
    runtime::{
        client::{Bound, Context, Provider},
        executor::{self, session},
        topology::lending,
    },
};
type ID = KeyTag<2>;

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
pub struct Tick<'d> {
    #[pin]
    #[manifold]
    pub interval: interval::Interval<'d, ID>,
    #[dispatcher(state)]
    pub target: route::Target<'d, ID>,
}

// SAFETY: Tick forwards shutdown and quiescence to its sole pinned interval.
// Its Target is an identity-only Copy value; clients own no native work.
// The interval's Resume proof covers timer retirement and subsequent release.
unsafe impl<'d> lending::raw::Resume<'d> for Tick<'d> where
    interval::Interval<'d, ID>: dispatch::raw::Resume<'d>
{
}

pub struct Guard<'app, 'd: 'app>(Bound<'app, 'd, Tick<'d>, route::Target<'d, ID>>);

impl<'d> Provider<'d> for Tick<'d> {
    type Client<'app> = Guard<'app, 'd> where Self: 'app, 'd: 'app;

    fn provide<'app>(context: Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where Self: 'app, 'd: 'app,
    {
        let (provider, bound) = context.into_parts();
        Guard(bound.bind(provider.get_ref().target))
    }
}

impl<'d> Tick<'d> {
    pub fn try_new(driver: &mut driver::Context<'_, 'd>) -> Result<Self, creation::Error> {
        let target = driver.driver_ref().targets::<ID>()
            .bind(SlotIndex::ZERO, route::Epoch::INITIAL);
        Ok(Self { interval: interval::Interval::<ID>::every_second(driver)?, target })
    }

    pub fn serve<'i, 'life: 'i, Q: executor::Startup + 'life>(
        self,
        app: impl executor::raw::App<'d>,
        session: session::Session<'i, 'life, 'd, Q>,
    ) where 'd: 'life {
        let target = self.target;
        let mut finish = session::Completion::new();
        let (result, matched) = session.with_provider(&mut finish, self, |cold| {
            let guard = cold.root_client();
            let matched = *guard.0 == target;
            let completed = match cold.admit(None) {
                Ok(session) => session.with_quiesce::<_, std::convert::Infallible, _>(
                    app, Duration::from_secs(2), |app| app.run().map(|_| ()),
                ),
                Err(failed) => failed.complete(),
            };
            (completed, matched)
        });
        assert!(matched, "client must retain the installed interval route");
        result.expect("provider session").expect("HTTP listener drive");
    }
}
