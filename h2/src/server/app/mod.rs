//! Static application binding for HTTP server carriers.

use std::{convert::Infallible, fmt::Debug, pin::Pin};

use crate::stream;
use dope::core::driver::{
    self,
    route::Identity,
    schedule::{app::Work, clock, ready},
};
use dope::manifold::app::receive;
use dope::manifold::network::{
    listener::{conn::Id, handler::failures},
    wire::{self, failure, open, terminal},
};
use o3::{
    buffer::{resident, storage::Shared},
    depot::capacity,
};
use resident::bound;
use sark_http::field::metadata::section::rules;

use sark_core::life::{self, exchange};
use sark_core::manifold::{schedule, server::drain};

use crate::{
    ServerRole,
    conn::{event, machine},
    frame::numbers,
    server::{
        state::Projection,
        task::{response::Deadline, timers},
    },
};

mod error;
pub use error::Error;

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
    streams: capacity::Count,
    data: u32,
}

impl Capacity {
    pub const fn new(streams: capacity::Count, data: u32) -> Self {
        Self { streams, data }
    }

    pub const fn streams(self) -> capacity::Count {
        self.streams
    }

    pub const fn data(self) -> u32 {
        self.data
    }
}

/// Header plan and resource layout known before a carrier is constructed.
pub trait Spec<'d, ID: Identity + 'd>: Sized {
    type Failure;
    type Fields: rules::Policy;
    type Evidence: event::Evidence;
    type Egress: bound::Bound + 'd;
    type State;
    type Work: Default;
    type Config;
    const TIMING: bool;
    const FAULT: bool;
    const ARM_AFTER_FLUSH: bool = false;
    type Build;

    fn layout(&self, limits: &Self::Config) -> Layout;

    fn state(&self, capacity: Capacity, limits: &Self::Config) -> Result<Self::State, Self::Build>;

    fn accept<M>(self: Pin<&Self>, owner: Id<'d, ID>, mode: &mut M) -> receive::Outcome
    where
        M: life::Mode<Id<'d, ID>, stream::Key>,
    {
        mode.observe(life::Event::SessionOpened(owner));
        receive::Outcome::Continue
    }

    fn expire<M, D>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut machine::Connection<
            'd,
            ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            Self::Evidence,
        >,
        owner: Id<'d, ID>,
        mode: &mut Projection<'_, 'd, M, D>,
        egress: &mut schedule::Egress,
    ) -> Deadline
    where
        M: life::Mode<Id<'d, ID>, stream::Key>,
        D: timers::Policy<'d>;

    fn drive<'work, M, P, const RETRY: bool>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut machine::Connection<
            'd,
            ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            Self::Evidence,
        >,
        workload: &mut Self::Work,
        limits: &Self::Config,
        work: Work<'work, 'd>,
        owner: Id<'d, ID>,
        wake: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
        mode: &mut M,
        report: &mut P,
        egress: schedule::Egress,
    ) -> Result<drain::Progress, Error<Self::Failure>>
    where
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: Diagnostic<Self::Failure, Id<'d, ID>>;

    fn has_work(
        self: Pin<&Self>,
        _state: &Self::State,
        _native: &mut machine::Connection<
            'd,
            ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            Self::Evidence,
        >,
        _limits: &Self::Config,
    ) -> bool {
        false
    }

    fn activity(state: &Self::State) -> schedule::Quiescence;

    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>>;

    fn closing<M>(
        self: Pin<&mut Self>,
        state: &mut Self::State,
        native: &mut machine::Connection<
            'd,
            ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            Self::Evidence,
        >,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, stream::Key>;

    fn retired<M>(
        self: Pin<&Self>,
        _state: &Self::State,
        _native: &machine::Connection<
            'd,
            ServerRole,
            Self::Fields,
            Shared<resident::State<'d>>,
            rules::RejectPush,
            Self::Evidence,
        >,
        owner: Id<'d, ID>,
        mode: &mut M,
    ) where
        M: life::Mode<Id<'d, ID>, stream::Key>,
    {
        mode.observe(life::Event::SessionClosed(owner));
    }
}

pub trait Response<O> {
    type Target;

    fn target(&mut self) -> Option<&mut Self::Target> {
        None
    }

    fn response<E: Debug + ?Sized>(target: &mut Self::Target, owner: O, cause: &E);
}

pub trait Diagnostic<E, O>: Response<exchange::Id<O, stream::Key>> {
    fn diagnostic(&mut self, _: O, cause: Error<E>) {
        drop(cause);
    }
}

pub(in crate::server) fn report<O, E: Debug + ?Sized, P: Response<O>>(
    report: &mut P,
    owner: O,
    cause: &E,
) {
    if let Some(target) = report.target() {
        P::response(target, owner, cause);
    }
}

pub(in crate::server) fn respond<C: Copy, M, E: Debug, P>(
    mode: &mut M,
    call: exchange::Id<C, stream::Key>,
    cause: &E,
    target: &mut P,
) where
    M: life::Mode<C, stream::Key>,
    P: Response<exchange::Id<C, stream::Key>>,
{
    if M::ENABLED {
        mode.diagnostic(cause);
    } else {
        report(target, call, cause);
    }
}

pub trait Fault<'d, W: wire::Spec, E, ID: Identity, B>:
    Diagnostic<E, Id<'d, ID>> + Response<Id<'d, ID>>
{
    fn open<'w>(&mut self, cause: open::Error<'w, W>)
    where
        'd: 'w,
    {
        drop(cause);
    }

    fn wire<'w>(&mut self, _: Id<'d, ID>, cause: terminal::Error<'w, W>)
    where
        'd: 'w,
    {
        drop(cause);
    }

    fn construction(&mut self, cause: B) {
        drop(cause);
    }

    fn failed(&mut self, _: Id<'d, ID>, cause: Error<E>) -> numbers::ErrorCode {
        numbers::ErrorCode::from(&cause)
    }
}

impl<O> Response<O> for failures::Close {
    type Target = Infallible;

    fn response<E: Debug + ?Sized>(target: &mut Infallible, _: O, _: &E) {
        match *target {}
    }
}

impl<E, O> Diagnostic<E, O> for failures::Close {}

impl<'d, W, E, ID: Identity, B> Fault<'d, W, E, ID, B> for failures::Close where
    W: wire::Spec<OpenFailure = failure::Never, TerminalFailure = failure::Never>
{
}
