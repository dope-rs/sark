use crate::{
    conn::{DataBlock, event},
    server::task::{Connection, WORK_LANES, run::Book, works::BUILD_LANE},
};
use dope::{core::driver::route::Identity, manifold::network::listener::conn};
use o3::{
    alloc,
    depot::{array::Index, map},
};
use sark_core::{
    body::credit,
    life::{self, Mode, Observer, audit},
    manifold::schedule::{self, Runtime, Wake},
};
use sark_http::field::metadata::section::rules;
use std::marker::PhantomData;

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
            rows: credit::Account::<Self>::try_new(|_origin| Runtime::try_bounded(plan, ()))?,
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

    pub(in crate::server) fn flow_wakes<F: rules::Policy, E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, F, E>,
    ) {
        self.rows.enter(|rows, _ledger| {
            while let Some(wake) = native.poll_wake() {
                rows.wake(wake);
            }
        });
    }

    pub(in crate::server) fn is_vacant(&self, lane: Index<N>) -> bool {
        self.rows.inspect(|rows| rows.is_vacant(lane))
    }

    pub(in crate::server) fn has_runnable(&self) -> bool {
        self.rows.inspect(|rows| rows.has_runnable())
    }

    pub fn progress(&self, egress: schedule::Egress) -> schedule::Quiescence {
        self.rows.inspect(|rows| rows.progress(egress))
    }

    pub fn wake(&mut self, wake: Wake<crate::Key>) -> usize {
        self.rows.enter(|rows, _ledger| rows.wake(wake))
    }

    pub fn wake_egress(&mut self) {
        self.rows.enter(|rows, _ledger| rows.wake_egress())
    }
}

impl<'d, R: super::Family<'d>> Requests<'d, R, WORK_LANES> {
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
        let res_ok = empty && carrier.protocol().queued() == 0;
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
