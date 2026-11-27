use std::convert::Infallible;

use dope::core::driver::schedule::app;
use o3::{buffer::resident, mem::slot};
use sark_core::{
    body::credit::{self, raw::Ledger, Loan},
    decode,
    manifold::{
        schedule,
        server::{Connection as _, Event, drain::{self, Events, Progress}},
        stream::Boundary,
    },
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{self, event, machine},
    server::{
        self, app as semantic,
        sync::{Book, Input, InputSlot, InputVacant},
    },
    stream,
};

type Connection<'d, R> = machine::Connection<
    'd, crate::ServerRole, <R as decode::Decode<'d>>::Plan, resident::Shared<'d>,
    rules::RejectPush, event::Ignore,
>;
type Incoming<'d, R> = Event<'d, Connection<'d, R>>;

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

pub trait Dispatch<'d>: decode::Decode<'d, Egress: 'd> + Sized
{
    type Incoming: decode::incoming::Incoming;

    fn begin<O: credit::Origin, C: Copy, P: semantic::Diagnostic<Infallible, C>>(
        &self,
        head: Self::Head,
        input: Loan<slot::Occupied<'_, Option<InputVacant<'_, 'd, Self>>>, O>,
        ledger: &mut Ledger<'_, O>,
        native: &mut Input<'_, 'd, Self, O>,
        key: stream::Key,
        boundary: Boundary,
        owner: C,
        report: &mut P,
    );

    fn push<O: credit::Origin, C: Copy, P: semantic::Diagnostic<Infallible, C>>(
        &self,
        input: Loan<slot::Occupied<'_, InputSlot<'_, 'd, Self>>, O>,
        ledger: &mut Ledger<'_, O>,
        native: &mut Input<'_, 'd, Self, O>,
        data: event::DataPayload<'d>,
        boundary: Boundary,
        owner: C,
        report: &mut P,
    );

    fn finish<O: credit::Origin, C: Copy, P: semantic::Diagnostic<Infallible, C>>(
        &self,
        input: Loan<slot::Occupied<'_, InputSlot<'_, 'd, Self>>, O>,
        ledger: &mut Ledger<'_, O>,
        native: &mut Input<'_, 'd, Self, O>,
        owner: C,
        report: &mut P,
    );

    fn respond<O: credit::Origin, C: Copy, P: semantic::Diagnostic<Infallible, C>>(
        &self,
        input: Loan<slot::Occupied<'_, InputSlot<'_, 'd, Self>>, O>,
        ledger: &mut Ledger<'_, O>,
        native: &mut Input<'_, 'd, Self, O>,
        owner: C,
        report: &mut P,
    ) -> schedule::ControlTurn<conn::DataBlock>;

    fn event<O: Copy, P: semantic::Diagnostic<Infallible, O>>(
        &self, book: &mut Book<'d, Self>, conn: &mut Connection<'d, Self>,
        limits: server::Config, event: Incoming<'d, Self>, owner: O, report: &mut P,
    ) {
        book.event(self, conn, limits, event, owner, report);
    }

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
    ) -> schedule::Report {
        book.pump::<ROUND, _, _, _>(conn, self, limits, egress, budget, owner, report)
    }

    fn clear(&self, book: &mut Book<'d, Self>, conn: &mut Connection<'d, Self>) {
        book.clear(conn);
    }
}
