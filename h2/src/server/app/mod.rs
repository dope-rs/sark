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
pub struct Turn<'a, 'work, 'd, O> {
    owner: O,
    work: app::Work<'work, 'd>,
    wake: ready::Target<'d>,
    driver: &'a mut driver::Local<'d>,
}

impl<'a, 'work, 'd, O> Turn<'a, 'work, 'd, O> {
    pub fn new(
        owner: O,
        work: app::Work<'work, 'd>,
        wake: ready::Target<'d>,
        driver: &'a mut driver::Local<'d>,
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

    pub fn driver(&mut self) -> &mut driver::Local<'d> {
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
    const HTTP: bool;

    fn next<'s, T, P: Response<O>>(
        &mut self,
        carrier: &mut Connection<'d, A, E>,
        events: &mut drain::Events<'_, 'd>,
        calls: Option<&'s mut schedule::Runtime<crate::stream::Key, T, conn::DataBlock>>,
        report: &mut P,
    ) -> Result<Option<(
        server::Event<'d, Connection<'d, A, E>>,
        Option<schedule::Occupied<'s, crate::stream::Key, T, conn::DataBlock>>,
    )>, conn::Error>;

    fn event<P: Response<O>>(
        &mut self,
        carrier: &mut Connection<'d, A, E>,
        event: server::Event<'d, Connection<'d, A, E>>,
        report: &mut P,
    ) -> Result<(), conn::Error>;

    fn claim(&mut self, key: crate::stream::Key);

    fn retired(&mut self, write: E::Retired);

    fn wake(&mut self, wake: schedule::Wake<crate::stream::Key>);

}

impl<'d, A, E, O> Exchange<'d, A, E, O> for ()
where
    E: event::Evidence,
    A: Application<'d, E, O>,
{
    const HTTP: bool = false;

    fn next<'s, T, P: Response<O>>(
        &mut self,
        carrier: &mut Connection<'d, A, E>,
        events: &mut drain::Events<'_, 'd>,
        calls: Option<&'s mut schedule::Runtime<crate::stream::Key, T, conn::DataBlock>>,
        _: &mut P,
    ) -> Result<Option<(
        server::Event<'d, Connection<'d, A, E>>,
        Option<schedule::Occupied<'s, crate::stream::Key, T, conn::DataBlock>>,
    )>, conn::Error> {
        use sark_core::manifold::stream::{Message as _, Section};
        let Some(event) = events.next(carrier) else {
            return Ok(None);
        };
        let key = match &event {
            server::Event::Head { section: Section::Initial, .. } => None,
            server::Event::Head { message, .. } | server::Event::Data { message, .. } => {
                Some(message.key())
            }
            server::Event::Reset { stream, .. } => Some(*stream),
            server::Event::Control | server::Event::Established | server::Event::Retired(_) => None,
        };
        let selected = match (key, calls) {
            (Some(key), Some(calls)) => calls.entry(key),
            _ => None,
        };
        Ok(Some((event, selected)))
    }

    fn event<P: Response<O>>(
        &mut self,
        _: &mut Connection<'d, A, E>,
        _: server::Event<'d, Connection<'d, A, E>>,
        _: &mut P,
    ) -> Result<(), conn::Error> { Ok(()) }

    fn claim(&mut self, _: crate::stream::Key) {}

    fn retired(&mut self, _: E::Retired) {}

    fn wake(&mut self, _: schedule::Wake<crate::stream::Key>) {}

}

pub trait Application<'d, E: event::Evidence, O>: Spec<'d, Egress: 'd> + Sized {
    type State;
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
        turn: &mut Turn<'_, '_, 'd, O>,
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

    fn wake(state: &mut Self::State, wake: schedule::Wake<crate::stream::Key>) -> bool;

    fn released(state: &mut Self::State);

    fn activity(state: &Self::State) -> schedule::Quiescence;
}

pub trait Timed<'d, E: event::Evidence, O>: Application<'d, E, O, Timing = timing::On> {
    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>>;
}
