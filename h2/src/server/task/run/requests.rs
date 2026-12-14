use crate::{
    conn::DataBlock,
    frame::numbers,
    server::response,
    server::task::{
        Connection, WORK_LANES, identify, response::Deadline, run::Book, timers::Due,
        works::BUILD_LANE,
    },
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::{
    alloc,
    depot::{array::Index, map},
};
use sark_core::http::{field::metadata::section::rules, owner::cause};
use sark_core::{
    body::credit,
    life::{self, Mode, Observer, audit},
    manifold::{
        deadline::{self, control},
        schedule::{self, Runtime},
    },
};
use std::{marker::PhantomData, pin::Pin};

pub struct Requests<'d, R: super::Family<'d>, const N: usize> {
    pub(in crate::server) rows: credit::Account<'d, Self>,
    family: PhantomData<fn() -> R>,
}

impl<'d, R: super::Family<'d>, const N: usize> credit::Family for Requests<'d, R, N> {
    type Rows<O: credit::Origin> = Runtime<crate::Key, R::Incoming<O>, DataBlock, N>;
}

impl<'d, R: super::Family<'d>, const N: usize> Requests<'d, R, N> {
    pub fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            rows: credit::Account::<Self>::try_new(|_origin| Runtime::try_new(plan))?,
            family: PhantomData,
        })
    }

    pub fn enter<U>(
        &mut self,
        work: impl for<'id, 'a> FnOnce(
            &mut Book<'a, R::Incoming<credit::Stored<'id>>, credit::Stored<'id>, N>,
        ) -> U,
    ) -> U {
        self.rows.enter(|requests, ledger| {
            work(&mut Book {
                requests,
                body_credit: ledger,
            })
        })
    }

    pub fn progress(&self, egress: schedule::Egress) -> schedule::Quiescence {
        self.rows.inspect(|rows| rows.progress(egress))
    }

    pub fn wake_egress(&mut self) {
        self.rows.enter(|rows, _ledger| rows.wake_egress())
    }
}

impl<'d, R: super::Family<'d>> Requests<'d, R, WORK_LANES> {
    pub fn expire<ID, M, S, F>(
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
        R: super::Worker<'d, ID>,
        M: Mode<conn::Id<'d, ID>, crate::Key>,
        S: control::State<'d, crate::Key, Due: Into<Due>>,
        F: rules::Policy,
    {
        let due = match mode.poll_expiry() {
            deadline::Poll::Idle => return Deadline::Ready,
            deadline::Poll::Renewed => return Deadline::Wake,
            deadline::Poll::Expired(due) => due,
        };
        let Due::Exchange { key, phase } = due.into() else {
            return Deadline::Critical;
        };
        let task = R::take_task(tasks, index, key);
        self.enter(|book| {
            let row = book.requests.occupied(key);
            let xchg = identify(conn, key);
            let expiry = if task.is_some() || row.is_some() {
                Some(xchg.begin_expiry(mode, phase))
            } else {
                None
            };
            if let Some(task) = task {
                R::cancel(router, task, xchg, mode);
            }
            if let Some(row) = row {
                response::entry::<_, _, _, _, _, WORK_LANES, true, false>(
                    row,
                    &mut book.body_credit,
                    carrier,
                    conn,
                    key,
                    mode,
                    numbers::ErrorCode::Cancel,
                );
            } else {
                let done = if expiry.is_some() {
                    carrier.egress().retire(key, numbers::ErrorCode::Cancel)
                } else {
                    carrier.ingress().cancel(key, numbers::ErrorCode::Cancel)
                };
                if let Some(write) = done {
                    write.release(mode, conn, cause::Staging::Reset);
                }
            }
            if let Some(expiry) = expiry {
                expiry.finish(mode.mode);
            }
            Deadline::Expired
        })
    }

    pub fn retired<ID: Identity + 'd, F, M>(
        &self,
        index: &R::Index,
        carrier: &Connection<'d, F>,
        owner: conn::Id<'d, ID>,
        mode: &mut M,
    ) where
        R: super::Worker<'d, ID>,
        F: rules::Policy,
        M: Mode<conn::Id<'d, ID>, crate::Key>,
    {
        let Some(observer) = mode.observer() else {
            return;
        };
        let count = R::task_count(index);
        let held = self.rows.retained();
        let (len, built) = self
            .rows
            .inspect(|rows| (rows.len(), !rows.is_vacant(Index::at::<BUILD_LANE>())));
        let empty = len == 0;
        let req_ok = empty && count == 0;
        let res_ok = empty && !carrier.protocol().has_output();
        Observer::audit(
            observer,
            owner,
            audit::Snapshot::default()
                .request(
                    len,
                    held.bytes(),
                    held.chunks().into_raw() as usize,
                    usize::from(built),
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
}
