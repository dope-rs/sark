use crate::server::task::response::Deadline;
use crate::{
    conn::{DataBlock, event},
    frame::numbers,
    server::{
        lane::Plan,
        response,
        task::{
            self, Connection, identify,
            timers::Due,
            works::{BUILD_LANE, Router},
        },
    },
    stream,
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::depot::array::Index;
use o3::{alloc, depot::map};
use sark_core::{
    body::credit,
    deadline::{
        self,
        control::{self, Transitions},
    },
    life::{self, Mode, Observer, audit, exchange},
    manifold::{
        schedule::{Runtime, Wake},
        stream::Boundary,
    },
};
use sark_http::{field::metadata::section::rules, owner::cause, payload::response::status::Code};
use std::pin::Pin;

pub struct Requests<I, const N: usize> {
    pub(in crate::server) requests: Runtime<stream::Key, I, DataBlock, N>,
    pub(in crate::server) body_credit: credit::raw::Account,
}

impl<I, const N: usize> Requests<I, N> {
    pub(in crate::server) fn flow_wakes<'d, F: rules::Policy, E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, F, E>,
    ) {
        while let Some(wake) = native.poll_wake() {
            self.requests.wake(wake);
        }
    }

    pub fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            requests: Runtime::try_bounded(plan, plan.capacity())?,
            body_credit: credit::raw::Account::new(),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }

    pub fn wake(&mut self, wake: Wake<stream::Key>) -> usize {
        self.requests.wake(wake)
    }

    pub fn wake_egress(&mut self) {
        self.requests.wake_egress()
    }

    pub fn close<'d, ID: Identity + 'd, F, M>(
        &mut self,
        carrier: &mut Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    ) where
        I: task::raw::Incoming<'d>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, stream::Key>,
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
        if !self.requests.is_empty() {
            for at in 0..self.requests.capacity() {
                let Some(entry) = self.requests.entry_at_mut(at) else {
                    continue;
                };
                let key = entry.key();
                unsafe {
                    response::raw::entry::<_, _, _, _, N, false, true>(
                        entry.into_inner(),
                        &mut self.body_credit,
                        carrier,
                        owner,
                        key,
                        mode,
                        numbers::ErrorCode::NoError,
                    );
                }
                exchange::Id::new(owner, key).retire(mode, life::Outcome::Cancelled);
            }
        }
        carrier.egress().clear(owner, mode);
    }
}

impl<I> Requests<I, 9> {
    pub fn retired<'d, ID: Identity + 'd, R, F, M>(
        &self,
        index: &R::Index,
        carrier: &Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    ) where
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, stream::Key>,
    {
        let Some(observer) = mode.observer() else {
            return;
        };
        let count = R::task_count(index);
        let held = self.body_credit.retained();
        let empty = self.requests.is_empty();
        let req_ok = empty && count == 0;
        let res_ok = empty && carrier.protocol().queued() == 0;
        Observer::audit(
            observer,
            owner,
            audit::Snapshot::default()
                .request(
                    self.requests.len(),
                    held.bytes(),
                    held.chunks().into_raw() as usize,
                    usize::from(!self.requests.is_vacant(Index::at::<BUILD_LANE>())),
                )
                .owner_bytes(usize::from(!req_ok))
                .owners(usize::from(!req_ok))
                .task(count, count, 0)
                .streams(0, 0, usize::from(count != 0))
                .wire_bytes(0)
                .stage_bytes(usize::from(!res_ok)),
        );
        Observer::observe(observer, life::Event::SessionClosed(owner));
    }

    pub fn reject_head<'d, ID, R, X>(
        &mut self,
        router: &mut Router<'_, R, R::Registry, R::Index>,
        conn: &mut Connection<'d, X::Fields>,
        key: stream::Key,
        boundary: Boundary,
        code: Code,
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
    ) where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
    {
        if matches!(boundary, Boundary::End) {
            turn.mode
                .observe(life::Event::InputFinished(identify(turn.owner, key)));
        }
        if let Err(code) = unsafe {
            response::raw::Status::<I::Tag>::queue::<_, conn::Id<'d, ID>, _, 9, true>(
                &mut self.requests,
                conn.egress(),
                key,
                turn.limits.max_outbound_bytes,
                code,
                turn.mode,
            )
        } {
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
        mode: &mut control::Project<'_, 'd, M, S, stream::Key>,
    ) -> Deadline
    where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        M: Mode<conn::Id<'d, ID>, stream::Key>,
        S: control::State<'d, stream::Key, Due: Into<Due>>,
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
                match self.requests.entry(key) {
                    Some(entry) => {
                        if expiry.is_none() {
                            expiry = Some(xchg.begin_expiry(mode, phase));
                        }
                        unsafe {
                            response::raw::entry::<_, _, _, _, 9, true, false>(
                                entry.into_inner(),
                                &mut self.body_credit,
                                carrier,
                                conn,
                                key,
                                mode,
                                numbers::ErrorCode::Cancel,
                            );
                        }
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
        key: stream::Key,
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
        code: numbers::ErrorCode,
    ) where
        I: task::raw::Incoming<'d>,
    {
        match self.requests.entry(key) {
            Some(entry) => unsafe {
                response::raw::entry::<_, _, _, _, 9, true, false>(
                    entry.into_inner(),
                    &mut self.body_credit,
                    native,
                    turn.owner,
                    key,
                    turn.mode,
                    code,
                )
            },
            None => response::raw::retire::<_, _, true, false>(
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
        key: stream::Key,
        code: numbers::ErrorCode,
        turn: &mut task::raw::Turn<'_, '_, 'd, X>,
    ) where
        ID: Identity + 'd,
        I: task::raw::Incoming<'d>,
        R: task::raw::Worker<'d, ID, Incoming = I>,
        X: Plan<'d, Conn = conn::Id<'d, ID>>,
    {
        self.retire(native, key, turn, code);
        R::reject(router, identify(turn.owner, key), turn.mode);
    }
}
