//! Deadline projection composed with one existing H1 lifecycle mode.

use std::fmt;

use dope::{
    core::driver::{route::Identity, schedule::clock},
    manifold::network::listener::conn,
};
use sark_core::{
    body::{credit, credit::Mode as _},
    life::{self, audit, exchange, sequence},
};
use sark_http::owner;

use crate::server::deadline::{self, domain};

/// Couples exchange deadlines to the same connection identity as lifecycle evidence.
pub struct View<'d, M, ID: Identity> {
    mode: M,
    state: domain::Domain<'d, ID>,
}

impl<'d, M, ID: Identity> View<'d, M, ID> {
    pub(super) const fn new(mode: M, state: domain::Domain<'d, ID>) -> Self {
        Self { mode, state }
    }
}

impl<'d, ID: Identity, M> deadline::Mode<'d, ID> for View<'d, M, ID>
where
    M: sequence::Mode<conn::Id<'d, ID>>,
{
    fn begin(&mut self, now: clock::Moment<'d>) -> clock::Moment<'d> {
        self.state.begin_turn(now);
        now
    }

    fn finish(
        &mut self,
        conn: conn::Id<'d, ID>,
        now: clock::Moment<'d>,
        head: deadline::Head,
        body: deadline::Body,
    ) -> deadline::Root<clock::Deadline<'d>> {
        self.state.turn(conn, now, head, body)
    }

    fn timeout(
        &mut self,
        conn: conn::Id<'d, ID>,
        now: clock::Moment<'d>,
    ) -> deadline::Due<conn::Id<'d, ID>, clock::Deadline<'d>> {
        self.state.timeout(conn, now)
    }
}

#[doc(hidden)]
pub struct Body<'a, 'd, ID: Identity, B> {
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    inner: B,
    state: &'a mut domain::Domain<'d, ID>,
}

impl<'d, ID: Identity, B> credit::Evidence for Body<'_, 'd, ID, B>
where
    B: credit::Evidence,
{
    type Change = credit::Mutation;

    fn record(&mut self, change: credit::Mutation) {
        if let credit::Mutation::Head = &change {
            self.state.admit_head(self.exchange);
        }
        if let Some(change) = B::Change::committed(change) {
            self.inner.record(change);
        }
    }
}

impl<'d, ID: Identity, M> life::Observer<conn::Id<'d, ID>, u64> for View<'d, M, ID>
where
    M: life::Mode<conn::Id<'d, ID>, u64>,
{
    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        life::Mode::diagnostic(&mut self.mode, cause);
    }

    fn observe(&mut self, event: life::Event<conn::Id<'d, ID>, u64>) {
        self.state.observe(event);
        if let Some(out) = self.mode.observer() {
            life::Observer::observe(out, event);
        }
    }

    fn audit(&mut self, conn: conn::Id<'d, ID>, state: audit::Snapshot) {
        if let Some(out) = self.mode.observer() {
            life::Observer::audit(out, conn, state);
        }
    }
}

impl<'d, ID: Identity, M> life::Mode<conn::Id<'d, ID>, u64> for View<'d, M, ID>
where
    M: life::Mode<conn::Id<'d, ID>, u64>,
{
    const ENABLED: bool = true;

    type Retention = M::Retention;
    type Observer = Self;

    type Body<'a>
        = Body<'a, 'd, ID, M::Body<'a>>
    where
        Self: 'a,
        'd: 'a;

    fn response_committed(
        &mut self,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        body_bytes: usize,
        charge: <Self::Retention as o3::buffer::hold::evidence::Mode>::Projection,
        linked: <Self::Retention as o3::buffer::hold::evidence::Mode>::Projection,
    ) {
        self.state.stamped(exchange, sark_core::deadline::timeline::Transition::ResponseCommitted);
        self.mode.response_committed(exchange, body_bytes, charge, linked);
    }

    fn retained(
        &mut self,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        proof: <Self::Retention as o3::buffer::hold::evidence::Mode>::Projection,
        change: sark_http::owner::Change,
    ) {
        self.mode.retained(exchange, proof, change);
    }

    fn observer(&mut self) -> Option<&mut Self::Observer> {
        Some(self)
    }

    fn body<'a>(&'a mut self, id: exchange::Id<conn::Id<'d, ID>, u64>) -> Self::Body<'a>
    where
        'd: 'a,
    {
        Body {
            exchange: id,
            inner: self.mode.body(id),
            state: &mut self.state,
        }
    }
}

impl<'d, ID: Identity, M> sequence::Mode<conn::Id<'d, ID>> for View<'d, M, ID>
where
    M: sequence::Mode<conn::Id<'d, ID>>,
{
    type Session = M::Session;
    type Response = life::response::Record;
    type TransportTag = M::TransportTag;

    fn ownership(&mut self, effect: owner::Effect<exchange::Id<conn::Id<'d, ID>, u64>>) {
        self.mode.ownership(effect);
    }
}
