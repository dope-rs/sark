use crate::server::app::{self, Spec};
use std::{fmt, pin};

use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn;
use dope::manifold::network::listener::handler::{Application, failures};
use dope::manifold::network::wire::{self, failure, open, terminal};

use crate::{
    frame::numbers,
    server::runtime::{
        app::{App, Http},
        output,
    },
};

pub(in crate::server) fn response<C: Copy, M, E: fmt::Debug>(
    mode: &mut M,
    exchange: sark_core::life::exchange::Id<C, crate::stream::Key>,
    cause: &E,
    report: &mut impl app::Response<C>,
) where
    M: sark_core::life::Mode<C, crate::stream::Key>,
{
    if M::ENABLED {
        mode.diagnostic(cause);
    } else {
        report.response(exchange.connection(), exchange.stream(), cause);
    }
}

pub trait Fault<'d, W: wire::Spec, E, ID: Identity, B>:
    app::Diagnostic<E, conn::Id<'d, ID>>
{
    fn open<'w>(&mut self, cause: open::Error<'w, W>)
    where
        'd: 'w,
    {
        drop(cause);
    }

    fn wire<'w>(&mut self, _: conn::Id<'d, ID>, cause: terminal::Error<'w, W>)
    where
        'd: 'w,
    {
        drop(cause);
    }

    fn construction(&mut self, cause: B) {
        drop(cause);
    }

    fn output(&mut self, _: conn::Id<'d, ID>, _: output::Failure) {}

    fn failed(&mut self, _: conn::Id<'d, ID>, cause: app::Error<E>) -> numbers::ErrorCode {
        numbers::ErrorCode::from(&cause)
    }
}

impl<O> app::Response<O> for failures::Close {}
impl<E, O> app::Diagnostic<E, O> for failures::Close {}

impl<'d, W, E, ID: Identity, B> Fault<'d, W, E, ID, B> for failures::Close
where
    W: wire::Spec<OpenFailure = failure::Never, TerminalFailure = failure::Never>,
{
    fn open<'w>(&mut self, cause: open::Error<'w, W>)
    where
        'd: 'w,
    {
        cause.eliminate()
    }

    fn wire<'w>(&mut self, _: conn::Id<'d, ID>, cause: terminal::Error<'w, W>)
    where
        'd: 'w,
    {
        cause.eliminate()
    }
}

impl<'w, 'd: 'w, ID: Identity, A, W, F, B, H, G>
    failures::Policy<'w, 'd, App<'d, ID, A, W, F, B, H, G>, ID> for App<'d, ID, A, W, F, B, H, G>
where
    A: Spec<'d, G>,
    W: wire::Spec + 'd,
    H: Http<'d, ID>,
    Self: Application<'w, 'd, ID, Wire = W>,
    F: Fault<'d, W, A::Failure, ID, <Self as Application<'w, 'd, ID>>::Build>,
{
    fn open_failed(app: pin::Pin<&mut Self>, cause: open::Error<'w, W>) {
        app.project().fault.open(cause);
    }

    fn wire_failed<'e>(
        app: pin::Pin<&mut Self>,
        _: &mut <Self as Application<'w, 'd, ID>>::Conn,
        conn: conn::Ctx<
            'e,
            'w,
            'd,
            ID,
            W,
            <Self as Application<'w, 'd, ID>>::Egress,
            <Self as Application<'w, 'd, ID>>::EgressTag,
            <Self as Application<'w, 'd, ID>>::EgressMode,
        >,
        cause: terminal::Error<'w, W>,
    ) {
        app.project().fault.wire(conn.id(), cause);
    }
}
