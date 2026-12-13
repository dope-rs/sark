//! Static application binding for HTTP server carriers.

use std::{fmt::Debug, pin::Pin};

use crate::{
    conn::event,
    server::{
        Connection,
        lane::Plan,
        runtime::input,
        task::{response::Deadline, run},
    },
};
use dope::core::driver::{self, route::Identity, schedule::clock};
use dope::manifold::app::receive;
use dope::manifold::network::{listener::conn::Id, wire};
use o3::{buffer::resident::bound, depot::map};
use sark_core::{
    deadline::control,
    life::{
        self, exchange,
        session::report::{Close, Report, Scope},
    },
    manifold::{schedule, server::drain},
};
use sark_http::field::metadata::section::rules;

mod error;
pub mod link;
pub use error::Error;

/// Header plan and resource layout known before a carrier is constructed.
pub trait Spec<'d, ID: Identity + 'd>: Sized {
    type Failure: Debug;
    type Fields: rules::Policy;
    type Evidence: event::Evidence;
    type Egress: bound::Bound + 'd;
    type State;
    type Work: Default;
    type Config;
    type Due;
    const TIMING: bool;
    const FAULT: bool;
    const ARM_AFTER_FLUSH: bool = false;
    type Build;

    fn layout(&self, limits: &Self::Config) -> Layout;

    fn state(&self, capacity: Capacity, limits: &Self::Config) -> Result<Self::State, Self::Build>;

    fn accept<M>(self: Pin<&Self>, owner: Id<'d, ID>, mode: &mut M) -> receive::Outcome
    where
        M: life::Mode<Id<'d, ID>, crate::Key>,
    {
        mode.observe(life::Event::SessionOpened(owner));
        receive::Outcome::Continue
    }

    fn drive<'s, 'w, 'work, W, X>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        input: input::Ingress<'_, 's, 'w, 'd, ID, Self, W>,
        workload: &mut Self::Work,
        turn: run::Turn<'_, 'work, 'd, X, Self::Config>,
        driver: &mut driver::Local<'d>,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, Error<Self::Failure>>
    where
        'd: 'w,
        W: wire::Spec + 'w,
        X: Plan<'d, Conn = Id<'d, ID>, Fields = Self::Fields, Evidence = Self::Evidence>;

    fn expire<M, S>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut Connection<'d, Self::Fields, Self::Evidence>,
        owner: Id<'d, ID>,
        mode: &mut control::Project<'_, 'd, M, S, crate::Key>,
        egress: &mut schedule::Egress,
    ) -> Deadline
    where
        M: life::Mode<Id<'d, ID>, crate::Key>,
        S: control::State<'d, crate::Key, Due: Into<Self::Due>>;

    fn has_work(
        self: Pin<&Self>,
        _state: &Self::State,
        _native: &mut Connection<'d, Self::Fields, Self::Evidence>,
        _limits: &Self::Config,
    ) -> bool {
        false
    }

    fn activity(state: &Self::State, egress: schedule::Egress) -> schedule::Quiescence;

    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>>;

    fn closing<M>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut Connection<'d, Self::Fields, Self::Evidence>,
        owner: Id<'d, ID>,
        mode: &mut M,
        close: Option<&mut Close>,
    ) where
        M: life::Mode<Id<'d, ID>, crate::Key>;

    fn retired<M>(
        self: Pin<&Self>,
        _state: &Self::State,
        _native: &Connection<'d, Self::Fields, Self::Evidence>,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, crate::Key>,
    {
        mode.observe(life::Event::SessionClosed(owner));
    }
}

/// Cold-path resource requirements supplied by one application.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    streams: usize,
    bytes: usize,
}

impl Layout {
    pub const fn new(streams: usize, bytes: usize) -> Self {
        Self { streams, bytes }
    }

    pub const fn streams(self) -> usize {
        self.streams
    }

    pub const fn bytes(self) -> usize {
        self.bytes
    }
}

/// Exact carrier capacities available to one application connection.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Capacity {
    streams: map::Plan,
    data: u32,
}

impl Capacity {
    pub const fn new(streams: map::Plan, data: u32) -> Self {
        Self { streams, data }
    }

    pub const fn streams(self) -> map::Plan {
        self.streams
    }

    pub const fn data(self) -> u32 {
        self.data
    }
}

pub(in crate::server) fn respond<C: Copy, M, P>(
    mode: &mut M,
    call: exchange::Id<C, crate::Key>,
    cause: &crate::conn::Error,
    report: &mut P,
) where
    M: life::Mode<C, crate::Key>,
    P: Report<C, crate::Key, crate::conn::Error>,
{
    if M::ENABLED {
        mode.diagnostic(cause);
    } else {
        report.protocol(Scope::Exchange(call), cause);
    }
}
