use crate::{
    conn::{DataBlock, event},
    frame::numbers,
    server::{
        lane::Plan,
        response::{self, status},
        task::{Connection, WORK_LANES, identify, response::Deadline, timers::Due, works::Router},
    },
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use sark_core::{
    body::credit,
    deadline::{
        self,
        control::{self, Transitions},
    },
    life::{self, Mode, exchange, session::report::Close},
    manifold::{
        schedule::{Records, Runtime},
        stream::Boundary,
    },
};
use sark_http::{field::metadata::section::rules, owner::cause, payload::response::status::Code};
use std::pin::Pin;

pub struct Book<'a, I, O: credit::Origin, const N: usize> {
    pub(in crate::server) requests: &'a mut Runtime<crate::Key, I, DataBlock, N>,
    pub(in crate::server) body_credit: credit::Ledger<'a, O>,
}

impl<I, O: credit::Origin, const N: usize> Book<'_, I, O, N> {
    pub(in crate::server) fn settled(&self, count: usize, close: Option<&mut Close>) {
        if let Some(report) = close {
            report.exchanges += count as u32;
            report.credit += self.body_credit.retained().bytes();
        }
    }

    pub fn close<'d, ID: Identity + 'd, F, M>(
        &mut self,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
        close: Option<&mut Close>,
    ) where
        I: super::Reset<'d, O>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, crate::Key>,
    {
        if let Some(ready) = carrier.next_event() {
            let write = match ready.get() {
                event::Event::EgressRetired { write } => Some(*write),
                event::Event::StreamReset {
                    retired,
                    validation: cause,
                    ..
                } => {
                    if let Some(cause) = cause {
                        M::diagnostic(mode, cause);
                    }
                    *retired
                }
                _ => None,
            };
            ready.discard();
            if let Some(write) = write {
                write.release(mode, owner, cause::Staging::PeerRetired);
            }
        }
        let count = self.requests.len();
        let mut rows = 0..self.requests.capacity();
        while !self.requests.is_empty()
            && let Some(entry) = Records::scan(self.requests, &mut rows)
        {
            let key = entry.key();
            response::entry::<_, _, _, _, O, N, false, true>(
                entry,
                &mut self.body_credit,
                carrier,
                owner,
                key,
                mode,
                numbers::ErrorCode::NoError,
            );
            exchange::Id::new(owner, key).retire(mode, life::Outcome::Cancelled);
        }
        carrier.egress().clear(owner, mode);
        self.settled(count, close);
    }
}

impl<I, O: credit::Origin> Book<'_, I, O, WORK_LANES> {
    pub fn reject_head<'d, ID, R, X>(
        &mut self,
        router: &mut Router<'_, R, R::Registry, R::Index>,
        conn: &mut Connection<'d, X::Fields>,
        key: crate::Key,
        boundary: Boundary,
        code: Code,
        turn: &mut super::Turn<'_, '_, 'd, X>,
    ) where
        ID: Identity + 'd,
        I: super::Reset<'d, O>,
        R: super::Worker<'d, ID, Incoming<O> = I>,
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
    {
        if matches!(boundary, Boundary::End) {
            turn.mode
                .observe(life::Event::InputFinished(identify(turn.owner, key)));
        }
        if let Err(code) = status::queue::<_, conn::Id<'d, ID>, _, WORK_LANES, true>(
            self.requests,
            conn.egress(),
            key,
            turn.limits.max_outbound_bytes,
            code,
            turn.mode,
        ) {
            self.rejected(conn, router, key, code, turn);
        }
    }

    pub fn expire<'d, ID, R, M, S, F>(
        &mut self,
        router: Pin<&mut R>,
        tasks: &mut R::Registry,
        conn: conn::Id<'d, ID>,
        index: &mut R::Index,
        carrier: &mut Connection<'d, F>,
        mode: &mut control::Project<'_, 'd, M, S, crate::Key>,
    ) -> Deadline
    where
        ID: Identity + 'd,
        I: super::Reset<'d, O>,
        R: super::Worker<'d, ID, Incoming<O> = I>,
        M: Mode<conn::Id<'d, ID>, crate::Key>,
        S: control::State<'d, crate::Key, Due: Into<Due>>,
        F: rules::Policy,
    {
        let due = match mode.poll_due() {
            deadline::Poll::Idle => return Deadline::Ready,
            deadline::Poll::Renewed => return Deadline::Wake,
            deadline::Poll::Expired(due) => due,
        };
        match due.into() {
            Due::Exchange { key, phase } => {
                let xchg = identify(conn, key);
                let mut expiry = None;
                if let Some(task) = R::take_task(tasks, index, key) {
                    expiry = Some(xchg.begin_expiry(mode, phase));
                    R::cancel(router, task, xchg, mode);
                }
                match self.requests.occupied(key) {
                    Some(entry) => {
                        if expiry.is_none() {
                            expiry = Some(xchg.begin_expiry(mode, phase));
                        }
                        response::entry::<_, _, _, _, O, WORK_LANES, true, false>(
                            entry,
                            &mut self.body_credit,
                            carrier,
                            conn,
                            key,
                            mode,
                            numbers::ErrorCode::Cancel,
                        );
                    }
                    None => {
                        let done = if expiry.is_some() {
                            carrier.egress().retire(key, numbers::ErrorCode::Cancel)
                        } else {
                            if let Some(observer) = mode.observer() {
                                Transitions::cancel(observer, key);
                            }
                            carrier.ingress().cancel(key, numbers::ErrorCode::Cancel)
                        };
                        if let Some(write) = done {
                            write.release(mode, conn, cause::Staging::Reset);
                        }
                    }
                }
                if let Some(expiry) = expiry {
                    expiry.finish(mode);
                }
                Deadline::Expired
            }
            Due::Critical => Deadline::Critical,
        }
    }

    pub(in crate::server) fn retire<'d, X: Plan<'d>>(
        &mut self,
        native: &mut Connection<'d, X::Fields>,
        key: crate::Key,
        turn: &mut super::Turn<'_, '_, 'd, X>,
        code: numbers::ErrorCode,
    ) where
        I: super::Reset<'d, O>,
    {
        match self.requests.occupied(key) {
            Some(entry) => response::entry::<_, _, _, _, O, WORK_LANES, true, false>(
                entry,
                &mut self.body_credit,
                native,
                turn.owner,
                key,
                turn.mode,
                code,
            ),
            None => response::retire::<_, _, true, false>(
                native.egress(),
                turn.owner,
                key,
                turn.mode,
                code,
            ),
        }
    }

    pub fn rejected<'d, ID, R, X>(
        &mut self,
        native: &mut Connection<'d, X::Fields>,
        router: &mut Router<'_, R, R::Registry, R::Index>,
        key: crate::Key,
        code: numbers::ErrorCode,
        turn: &mut super::Turn<'_, '_, 'd, X>,
    ) where
        ID: Identity + 'd,
        I: super::Reset<'d, O>,
        R: super::Worker<'d, ID, Incoming<O> = I>,
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
    {
        self.retire(native, key, turn, code);
        R::reject(router, identify(turn.owner, key), turn.mode);
    }
}
