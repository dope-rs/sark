use crate::server::app;
use std::{convert::Infallible, marker};

use dope::core::driver::schedule::clock;
use o3::buffer::hold::limits;
use sark_core::{
    decode,
    manifold::{
        schedule,
        server::{self, drain, timing},
    },
};
use sark_http::field::metadata::section::{
    self,
    state::{RetainedHead, Selected},
};

pub(crate) type Connection<'d, A, E = crate::conn::event::Retirement> =
    crate::server::runtime::Connection<'d, A, E>;

pub(crate) type State<'d, ID, A> = <A as app::Application<
    'd,
    crate::conn::event::Retirement,
    dope::manifold::network::listener::conn::Id<'d, ID>,
>>::State;

pub trait Retention {
    type Retention;

    fn try_retention(&self) -> Result<Self::Retention, limits::Error>;

    fn retention(admitted: &Self::Retention) -> limits::Bound;
}

/// Selects the generated decoder; `Egress` covers both applications' retained output.
pub trait Select<'d, R: decode::Decode<'d>>: app::Spec<'d> + Retention {
    const ENABLED: bool;

    fn try_head(
        router: &R,
        head: RetainedHead<<Self::Fields as section::Policy>::Block, Selected<Self::Fields>>,
    ) -> Result<R::Head, decode::HeadError<R::Cause>>;
}

/// The generated application's native header plan, with no companion state.
#[doc(hidden)]
pub struct Native<R>(marker::PhantomData<fn() -> R>);

impl<R> Native<R> {
    pub const fn new() -> Self {
        Self(marker::PhantomData)
    }
}

impl<'d, R: decode::Decode<'d>> app::Spec<'d> for Native<R> {
    type Failure = Infallible;
    type Fields = R::Plan;
    type Egress = R::Egress;

    fn layout(&self) -> app::Layout {
        app::Layout::new(0, 0)
    }
}

impl<R> Retention for Native<R> {
    type Retention = ();

    fn try_retention(&self) -> Result<(), limits::Error> {
        Ok(())
    }

    fn retention(_: &()) -> limits::Bound {
        limits::Bound::new(0)
    }
}

impl<'d, R: decode::Decode<'d>> Select<'d, R> for Native<R> {
    const ENABLED: bool = false;

    fn try_head(
        router: &R,
        head: RetainedHead<<R::Plan as section::Policy>::Block, Selected<R::Plan>>,
    ) -> Result<R::Head, decode::HeadError<R::Cause>> {
        router.try_head(head)
    }
}

impl<'d, E: crate::conn::event::Evidence, O, R> app::Application<'d, E, O> for Native<R>
where
    R: decode::Decode<'d, Egress: 'd>,
{
    type State = ();
    type Selection = ();
    type Timing = timing::On;
    type Build = Infallible;

    fn state(&self, _: app::Capacity) -> Result<(), Infallible> {
        Ok(())
    }

    fn drive<H: app::Exchange<'d, Self, E, O>, P: app::Diagnostic<Self::Failure, O>>(
        &mut self,
        _: &mut (),
        carrier: &mut Connection<'d, Self, E>,
        turn: &mut app::Turn<'_, '_, '_, 'd, O>,
        _: schedule::Egress,
        http: &mut H,
        report: &mut P,
    ) -> Result<drain::Progress, app::Error<Self::Failure>> {
        let mut drain = drain::Events::new(turn.work());
        while http.next(carrier, &mut drain, None, report)
            .map_err(app::Error::Connection)?
            .is_some()
        {}
        Ok(drain.finish())
    }

    fn close(&mut self, _: &mut (), _: &mut Connection<'d, Self, E>, _: O) {}

    fn selected(_: Option<&()>, _: &server::Event<Connection<'d, Self, E>>) -> bool {
        false
    }

    fn wake(_: &mut (), _: schedule::Wake<crate::stream::Key>) -> bool {
        false
    }

    fn released(_: &mut ()) {}

    fn activity(_: &()) -> schedule::Quiescence {
        schedule::Quiescence::Quiet
    }
}

impl<'d, E: crate::conn::event::Evidence, O, R> app::Timed<'d, E, O> for Native<R>
where
    R: decode::Decode<'d, Egress: 'd>,
{
    fn deadline(&self, _: &()) -> Option<clock::Deadline<'d>> {
        None
    }
}
