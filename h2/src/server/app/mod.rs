//! Static application binding for HTTP server carriers.

use dope::core::driver::{
    self,
    schedule::{app, clock, ready},
};
use o3::{buffer::resident, depot::capacity};
use resident::bound;
use sark_http::field::metadata::section::rules;

use sark_core::manifold::{
    schedule,
    server::{self, drain, timing},
};

use crate::{
    conn::{self, event},
    server::runtime::Connection,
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

/// Borrowed resources for one application admission turn.
pub struct Turn<'a, 'work, 'borrow, 'd, O> {
    owner: O,
    work: app::Work<'work, 'd>,
    wake: ready::Target<'d>,
    driver: &'a mut driver::Context<'borrow, 'd>,
}

impl<'a, 'work, 'borrow, 'd, O> Turn<'a, 'work, 'borrow, 'd, O> {
    pub fn new(
        owner: O,
        work: app::Work<'work, 'd>,
        wake: ready::Target<'d>,
        driver: &'a mut driver::Context<'borrow, 'd>,
    ) -> Self {
        Self {
            owner,
            work,
            wake,
            driver,
        }
    }

    pub fn owner(&self) -> O
    where
        O: Copy,
    {
        self.owner
    }

    pub const fn work(&self) -> app::Work<'work, 'd> {
        self.work
    }

    pub const fn wake(&self) -> ready::Target<'d> {
        self.wake
    }

    pub fn driver(&mut self) -> &mut driver::Context<'borrow, 'd> {
        self.driver
    }
}

/// Header plan and resource layout known before a carrier is constructed.
pub trait Spec<'d> {
    type Failure;
    type Fields: rules::Policy;
    type Egress: bound::Bound;

    fn layout(&self) -> Layout;
}

pub trait Response<O> {
    fn response(&mut self, _: O, _: crate::stream::Key, _: &dyn std::fmt::Debug) {}
}

pub trait Diagnostic<E, O>: Response<O> {
    fn diagnostic(&mut self, _: O, cause: Error<E>) { drop(cause); }
}

pub trait Exchange<'d, A, E, O>
where
    E: event::Evidence,
    A: Application<'d, E, O>,
{
    fn next<P: Response<O>>(
        &mut self,
        carrier: &mut Connection<'d, A, E>,
        events: &mut drain::Events<'_, 'd>,
        selected: Option<&A::Selection>,
        report: &mut P,
    ) -> Result<Option<server::Event<Connection<'d, A, E>>>, conn::Error>;

    fn wake(&mut self, wake: schedule::Wake<crate::stream::Key>);

}

impl<'d, A, E, O> Exchange<'d, A, E, O> for ()
where
    E: event::Evidence,
    A: Application<'d, E, O>,
{
    fn next<P: Response<O>>(
        &mut self,
        carrier: &mut Connection<'d, A, E>,
        events: &mut drain::Events<'_, 'd>,
        _: Option<&A::Selection>,
        _: &mut P,
    ) -> Result<Option<server::Event<Connection<'d, A, E>>>, conn::Error> {
        Ok(events.next(carrier))
    }

    fn wake(&mut self, _: schedule::Wake<crate::stream::Key>) {}

}

pub trait Application<'d, E: event::Evidence, O>: Spec<'d, Egress: 'd> + Sized {
    type State;
    type Selection;
    type Timing;
    type Build;

    fn state(&self, capacity: Capacity) -> Result<Self::State, Self::Build>;

    fn reserve<'work>(work: app::Work<'work, 'd>) -> impl Sized + 'work {
        work.share::<2>()
    }

    fn drive<H: Exchange<'d, Self, E, O>, P: Diagnostic<Self::Failure, O>>(
        &mut self,
        state: &mut Self::State,
        carrier: &mut Connection<'d, Self, E>,
        turn: &mut Turn<'_, '_, '_, 'd, O>,
        egress: schedule::Egress,
        http: &mut H,
        report: &mut P,
    ) -> Result<drain::Progress, Error<Self::Failure>>;

    fn close(
        &mut self,
        state: &mut Self::State,
        carrier: &mut Connection<'d, Self, E>,
        owner: O,
    );

    fn selected(
        state: Option<&Self::Selection>,
        event: &server::Event<Connection<'d, Self, E>>,
    ) -> bool;

    fn wake(state: &mut Self::State, wake: schedule::Wake<crate::stream::Key>) -> bool;

    fn released(state: &mut Self::State);

    fn activity(state: &Self::State) -> schedule::Quiescence;
}

pub trait Timed<'d, E: event::Evidence, O>: Application<'d, E, O, Timing = timing::On> {
    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>>;
}
