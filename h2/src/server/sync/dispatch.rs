use std::convert::Infallible;

use dope::core::driver::schedule::app;
use o3::buffer::resident;
use sark_core::{
    decode::{self, request},
    manifold::{
        schedule,
        server::{Connection as _, Event, drain::{self, Events, Progress}},
    },
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{event, machine},
    server::{
        self, app as semantic,
        state::exchange::{Deferred, Routed},
        sync::{Book, book::ingress},
    },
};

type Connection<'d, R> = machine::Connection<
    crate::ServerRole, <R as decode::Decode<'d>>::Plan, resident::Shared<'d>,
    rules::RejectPush, event::Ignore,
>;
type Incoming<'d, R> = Event<Connection<'d, R>>;

pub trait Budget {
    type Permit;
    fn permit(&mut self) -> Option<Self::Permit>;
}

impl Budget for () {
    type Permit = ();
    fn permit(&mut self) -> Option<()> { Some(()) }
}

impl<'work, 'd> Budget for app::Work<'work, 'd> {
    type Permit = app::Permit<'work, 'd>;
    fn permit(&mut self) -> Option<Self::Permit> { app::Work::permit(*self) }
}

pub trait Dispatch<'d, S = <<Self as decode::Decode<'d>>::Head as request::Head<'d>>::Start>:
    decode::Decode<'d, Prepared: request::Synchronous<'d>, Egress: 'd> + Sized
{
    fn event<O: Copy, P: semantic::Diagnostic<Infallible, O>>(
        &self, book: &mut Book<'d, Self>, conn: &mut Connection<'d, Self>,
        limits: server::Config, event: Incoming<'d, Self>, owner: O, report: &mut P,
    );

    fn events(
        &self, book: &mut Book<'d, Self>, conn: &mut Connection<'d, Self>,
        limits: server::Config,
    ) {
        let mut report = dope::manifold::network::listener::handler::failures::Close;
        while let Some(ready) = conn.ready() {
            let event = drain::Ready::take(ready);
            self.event(book, conn, limits, event, (), &mut report);
        }
        self.pump::<false, _, _, _>(
            book, conn, limits, schedule::Egress::Unchanged, (), (), &mut report,
        );
    }

    fn drive<O: Copy, P: semantic::Diagnostic<Infallible, O>>(
        &self, book: &mut Book<'d, Self>, conn: &mut Connection<'d, Self>,
        limits: server::Config, work: app::Work<'_, 'd>, owner: O, report: &mut P,
    ) -> Progress {
        let progress = {
            let _reserve = work.share::<2>();
            let mut drain = Events::new(work);
            while let Some(event) = drain.next(conn) {
                self.event(book, conn, limits, event, owner, report);
            }
            drain.finish()
        };
        self.pump::<true, _, _, _>(
            book, conn, limits, schedule::Egress::Unchanged, work, owner, report,
        );
        if conn.ingress().is_blocked() && book.has_ready() {
            self.pump::<false, _, _, _>(
                book, conn, limits, schedule::Egress::Unchanged, work, owner, report,
            );
        }
        progress
    }

    fn pump<const ROUND: bool, B: Budget, O: Copy, P: semantic::Diagnostic<Infallible, O>>(
        &self, book: &mut Book<'d, Self>, conn: &mut Connection<'d, Self>,
        limits: server::Config, egress: schedule::Egress, budget: B, owner: O, report: &mut P,
    ) -> schedule::Report;

    fn clear(&self, book: &mut Book<'d, Self>, conn: &mut Connection<'d, Self>);
}

impl<'d, R, S> Dispatch<'d, S> for R
where
    R: decode::Decode<'d, Egress: 'd>,
    R::Head: request::Head<'d, Start = S>,
    R::Prepared: request::Synchronous<'d>,
    S: ingress::head::Begin<'d, R>,
    <S as request::Selection>::Deferred<Routed<'d, R>>: Deferred<'d, R>,
{
    fn event<O: Copy, P: semantic::Diagnostic<Infallible, O>>(
        &self, book: &mut Book<'d, Self>, conn: &mut Connection<'d, Self>,
        limits: server::Config, event: Incoming<'d, Self>, owner: O, report: &mut P,
    ) {
        ingress::Ingress::new(book, conn).event(self, limits, event, owner, report);
    }

    fn pump<const ROUND: bool, B: Budget, O: Copy, P: semantic::Diagnostic<Infallible, O>>(
        &self, book: &mut Book<'d, Self>, conn: &mut Connection<'d, Self>,
        limits: server::Config, egress: schedule::Egress, budget: B, owner: O, report: &mut P,
    ) -> schedule::Report {
        book.pump::<ROUND, _, _, _>(conn, self, limits, egress, budget, owner, report)
    }

    fn clear(&self, book: &mut Book<'d, Self>, conn: &mut Connection<'d, Self>) {
        book.clear(conn);
    }
}
