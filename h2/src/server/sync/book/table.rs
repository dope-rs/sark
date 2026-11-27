use o3::buffer::resident;
use sark_core::{
    manifold::schedule,
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{event, machine},
    server,
    server::{
        sync::{Dispatch, book::{self, Book, driver}},
    },
};

impl<'d, R> Book<'d, R>
where
    R: Dispatch<'d>,
{
    pub(in crate::server::sync) fn pump<'a, const ROUND: bool, B, O, D>(
        &'a mut self,
        conn: &'a mut machine::Connection<
            'd, crate::ServerRole,
            R::Plan,
            resident::Shared<'d>,
            rules::RejectPush,
            event::Ignore,
        >,
        router: &'a R,
        limits: server::Config,
        egress: schedule::Egress,
        permit: B,
        owner: O,
        report: &'a mut D,
    ) -> schedule::Report
    where
        'd: 'a,
        B: crate::server::sync::Budget,
        O: Copy,
        D: crate::server::app::Diagnostic<std::convert::Infallible, O>,
    {
        while let Some(wake) = conn.flow().poll_wake() { self.runtime.wake(wake); }
        if matches!(egress, schedule::Egress::Released) { self.runtime.wake_egress(); }
        let driver = &mut driver::Driver {
            connection: conn,
            router,
            limits,
            credit: &mut self.credit,
            permit,
            owner,
            report,
        };
        let mut round = self.runtime.round::<ROUND>();
        while let Some((entry, advance)) = round.next() {
            let Some(permit) = driver.permit() else { break; };
            let class = advance.class();
            advance.record(driver.turn(permit, entry, class));
        }
        round.finish().1
    }

    pub(in crate::server::sync) fn clear(
        &mut self,
        conn: &mut machine::Connection<
            'd, crate::ServerRole,
            R::Plan,
            resident::Shared<'d>,
            rules::RejectPush,
            event::Ignore,
        >,
    )
    {
        if !self.runtime.is_empty() {
            for index in 0..self.runtime.capacity() {
                let Some(stream) = self.runtime.key_at(index) else {
                    continue;
                };
                if let Some(entry) = self.runtime.entry(stream) {
                    match unsafe { book::raw::close(entry.into_inner(), &mut self.credit, conn) } {
                        Ok(()) => {}
                        Err(error) => conn.streams().cancel(stream, error.code()),
                    }
                }
            }
        }
        self.runtime.clear();
    }
}
