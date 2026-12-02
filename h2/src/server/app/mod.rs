//! Static application binding for HTTP server carriers.

use dope::core::driver::{
    self,
    schedule::{app, clock, ready},
};
use o3::{
    base::cell::region,
    buffer::resident,
    depot::{capacity, index::set},
    mem::slot,
};
use resident::bound;
use sark_http::field::metadata::section::rules;

use sark_core::manifold::{
    schedule,
    server::{drain, timing},
};

use crate::{
    conn::{self, event},
    server::runtime::{Connection, Drain, Read},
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
pub trait Spec<'d, R>: Sized {
    type Failure;
    type Fields: rules::Policy;
    type Egress: bound::Bound + 'd;
    type State;
    type Timing;
    type Build;

    fn layout(&self) -> Layout;

    fn state(&self, capacity: Capacity) -> Result<Self::State, Self::Build>;

    fn accepts(head: &<Self::Fields as sark_http::field::metadata::section::Policy>::Block)
    -> bool;

    fn reserve<'work>(work: app::Work<'work, 'd>) -> app::Reservation<'work, 'd> {
        work.share::<2>()
    }

    fn drive<'a, 'work, E, O, H, P>(
        &mut self,
        state: &mut Self::State,
        read: &mut Read<'a, 'work, 'd, Self, E, O, H, P, R>,
    ) -> Result<drain::Progress, Error<Self::Failure>>
    where
        E: event::Evidence,
        O: Copy,
        P: Diagnostic<Self::Failure, O>,
        Read<'a, 'work, 'd, Self, E, O, H, P, R>: Drain<'d, App = Self, Router = R, Evidence = E>;

    fn close<E: event::Evidence, O: Copy>(
        &mut self,
        state: &mut Self::State,
        carrier: &mut Connection<'d, Self, E, R>,
        owner: O,
    );

    fn wake(state: &mut Self::State, wake: schedule::Wake<crate::stream::Key>) -> bool;

    fn released(state: &mut Self::State);

    fn activity(state: &Self::State) -> schedule::Quiescence;
}

pub trait Response<O> {
    fn response(&mut self, _: O, _: crate::stream::Key, _: &dyn std::fmt::Debug) {}
}

pub trait Diagnostic<E, O>: Response<O> {
    fn diagnostic(&mut self, _: O, cause: Error<E>) {
        drop(cause);
    }
}

pub trait Select<'d, R, G>: Spec<'d, G> {
    const ENABLED: bool;

    fn begin<ID, M, P>(
        router: std::pin::Pin<&mut R>,
        head: sark_http::field::metadata::section::state::RetainedHead<
            <Self::Fields as sark_http::field::metadata::section::Policy>::Block,
            sark_http::field::metadata::section::state::Selected<Self::Fields>,
        >,
        book: &mut crate::server::task::Requests<'d, R, 9>,
        tasks: &mut crate::server::task::TaskTable,
        index: &mut crate::server::task::TaskIndex<R::Task>,
        mode: &mut M,
        limits: crate::server::Config,
        turn: &mut Turn<'_, '_, 'd, dope::manifold::network::listener::conn::Id<'d, ID>>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            Self::Fields,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
        key: crate::stream::Key,
        boundary: sark_core::manifold::stream::Boundary,
        report: &mut P,
    ) -> Result<core::ops::ControlFlow<crate::frame::numbers::ErrorCode>, crate::conn::Error>
    where
        ID: dope::core::driver::route::Identity + 'd,
        R: crate::server::task::TaskCases<'d, ID>,
        M: crate::server::task::Transitions<dope::manifold::network::listener::conn::Id<'d, ID>>,
        P: Response<dope::manifold::network::listener::conn::Id<'d, ID>>;
}

pub type Slot<'id, 'a, C> = region::Value<region::Identity<'id>, slot::raw::Vacant<'a, C>>;
pub type Ready<'id, 'a, I> =
    region::Value<region::Identity<'id>, set::Entry<&'a set::State<I, usize, 3>, I, usize, 3>>;
pub type Io<'id, 'a, I> = region::Value<region::Identity<'id>, &'a mut I>;
pub type Begin<'id, 'a, 'row, C> = region::Value<
    region::Identity<'id>,
    slot::Occupied<'a, schedule::Vacant<'row, crate::stream::Key, C, conn::DataBlock, 7>>,
>;

/// # Safety
/// Publish only the selected call and return completed call payloads initialized.
pub unsafe trait Application<'d> {
    /// # Safety
    /// The vacancy and ready entry belong to this same selected call.
    unsafe fn begin_call<'id>(
        head: Self::CallHead,
        limits: &Self::CallLimits,
        call: Begin<'id, '_, '_, Self::Call>,
        ready: Ready<'id, '_, Self::CallIndex>,
        boundary: sark_core::manifold::stream::Boundary,
    );

    type Call;
    type CallHead;
    type CallIo;
    type CallIndex;
    type CallLimits;

    /// # Safety
    /// The slot contains completed Input from the same IO and ready row.
    /// Consume Input once and initialize the slot before returning.
    unsafe fn respond_call<'id>(
        call: Slot<'id, '_, Self::Call>,
        ready: Ready<'id, '_, Self::CallIndex>,
        io: Io<'id, '_, Self::CallIo>,
        limits: &Self::CallLimits,
    );
}

pub trait Timed<'d, R>: Spec<'d, R, Timing = timing::On> {
    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>>;
}

impl<'d, R> Spec<'d, R> for ()
where
    R: sark_core::manifold::task::app::Spec<'d>,
{
    type Failure = core::convert::Infallible;
    type Fields = R::Plan;
    type Egress = R::Egress;
    type State = ();
    type Timing = timing::On;
    type Build = core::convert::Infallible;

    fn layout(&self) -> Layout {
        Layout::new(0, 0)
    }

    fn state(&self, _: Capacity) -> Result<(), Self::Build> {
        Ok(())
    }

    fn accepts(_: &<Self::Fields as sark_http::field::metadata::section::Policy>::Block) -> bool {
        false
    }

    fn drive<'a, 'work, E, O, H, P>(
        &mut self,
        _: &mut (),
        read: &mut Read<'a, 'work, 'd, Self, E, O, H, P, R>,
    ) -> Result<drain::Progress, Error<Self::Failure>>
    where
        E: event::Evidence,
        O: Copy,
        P: Diagnostic<Self::Failure, O>,
        Read<'a, 'work, 'd, Self, E, O, H, P, R>: Drain<'d, App = Self, Router = R, Evidence = E>,
    {
        read.egress = schedule::Egress::Unchanged;
        let mut events = drain::Events::new(read.turn.work());
        loop {
            match read.next(&mut events, ()).map_err(Error::Connection)? {
                core::ops::ControlFlow::Break(()) => break,
                core::ops::ControlFlow::Continue(event) => drop(event),
            }
        }
        Ok(events.finish())
    }

    fn close<E: event::Evidence, O: Copy>(
        &mut self,
        _: &mut (),
        _: &mut Connection<'d, Self, E, R>,
        _: O,
    ) {
    }

    fn wake(_: &mut (), _: schedule::Wake<crate::stream::Key>) -> bool {
        false
    }

    fn released(_: &mut ()) {}

    fn activity(_: &()) -> schedule::Quiescence {
        schedule::Quiescence::Quiet
    }
}

impl<'d, R> Select<'d, R, R> for ()
where
    R: sark_core::manifold::task::app::Spec<'d>,
{
    const ENABLED: bool = false;

    fn begin<ID, M, P>(
        router: std::pin::Pin<&mut R>,
        head: sark_http::field::metadata::section::state::RetainedHead<
            <Self::Fields as sark_http::field::metadata::section::Policy>::Block,
            sark_http::field::metadata::section::state::Selected<Self::Fields>,
        >,
        book: &mut crate::server::task::Requests<'d, R, 9>,
        tasks: &mut crate::server::task::TaskTable,
        index: &mut crate::server::task::TaskIndex<R::Task>,
        mode: &mut M,
        limits: crate::server::Config,
        turn: &mut Turn<'_, '_, 'd, dope::manifold::network::listener::conn::Id<'d, ID>>,
        connection: &mut crate::conn::machine::Connection<
            'd,
            crate::ServerRole,
            Self::Fields,
            o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
        >,
        key: crate::stream::Key,
        boundary: sark_core::manifold::stream::Boundary,
        report: &mut P,
    ) -> Result<core::ops::ControlFlow<crate::frame::numbers::ErrorCode>, crate::conn::Error>
    where
        ID: dope::core::driver::route::Identity + 'd,
        R: crate::server::task::TaskCases<'d, ID>,
        M: crate::server::task::Transitions<dope::manifold::network::listener::conn::Id<'d, ID>>,
        P: Response<dope::manifold::network::listener::conn::Id<'d, ID>>,
    {
        R::begin(
            router,
            head,
            book,
            connection,
            key,
            boundary,
            turn.owner(),
            turn.wake(),
            tasks,
            index,
            turn.work(),
            limits,
            mode,
            report,
        )
    }
}

impl<'d, R> Timed<'d, R> for ()
where
    R: sark_core::manifold::task::app::Spec<'d>,
{
    fn deadline(&self, _: &()) -> Option<clock::Deadline<'d>> {
        None
    }
}
