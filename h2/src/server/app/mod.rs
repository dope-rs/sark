//! Static application binding for HTTP server carriers.

use std::{convert::Infallible, fmt::Debug, ops::ControlFlow, pin::Pin};

use crate::stream;
use dope::core::driver::{
    self,
    route::Identity,
    schedule::{
        app::{Reservation, Work},
        clock, ready,
    },
};
use dope::manifold::network::{
    listener::{conn::Id, handler::failures},
    wire::{self, failure, open, terminal},
};
use o3::{
    buffer::{resident, storage::Shared},
    depot::{capacity, map::direct},
};
use resident::bound;
use sark_http::field::metadata::section::{
    self, rules,
    state::{RetainedHead, Selected},
};

use sark_core::life::{self, exchange};
use sark_core::manifold::{
    schedule,
    server::{drain, timing},
    stream::Boundary,
    task::app,
};

use crate::{
    ServerRole,
    conn::{self, event, machine},
    frame::numbers,
    server::{
        self,
        runtime::{Drain, Read},
        task::{self, registry, timers},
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

/// Borrowed resources for one application admission turn.
pub struct Turn<'a, 'work, 'd, O> {
    owner: O,
    work: Work<'work, 'd>,
    wake: ready::Target<'d>,
    driver: &'a mut driver::Local<'d>,
}

impl<'a, 'work, 'd, O> Turn<'a, 'work, 'd, O> {
    pub fn new(
        owner: O,
        work: Work<'work, 'd>,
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

    pub const fn work(&self) -> Work<'work, 'd> {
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

    fn is_request(head: &<Self::Fields as section::Policy>::Block) -> bool;

    fn reserve<'work>(work: Work<'work, 'd>) -> Reservation<'work, 'd> {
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

    fn activity(state: &Self::State) -> schedule::Quiescence;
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

pub trait Select<'d, R, G>: Spec<'d, G> {
    const ENABLED: bool;

    fn wake(
        _: &mut Self::State,
        requests: &mut schedule::Runtime<stream::Key, R::Incoming, conn::DataBlock, 9>,
        wake: schedule::Wake<stream::Key>,
        parent: ready::Target<'d>,
    ) where
        R: task::RequestTypes<'d>,
    {
        if requests.wake(wake) != 0 {
            parent.wake();
        }
    }

    fn released(
        _: &mut Self::State,
        requests: &mut schedule::Runtime<stream::Key, R::Incoming, conn::DataBlock, 9>,
    ) where
        R: task::RequestTypes<'d>,
    {
        requests.wake_egress();
    }

    fn closing<E: event::Evidence, O: Copy, M>(
        &mut self,
        _: &mut Self::State,
        _: &mut machine::Connection<
            'd, ServerRole, Self::Fields, Shared<resident::State<'d>>, rules::RejectPush, E,
        >,
        owner: O,
        mode: &mut M,
    ) where
        M: life::Mode<O, stream::Key>,
    {
        mode.observe(life::Event::SessionClosing(owner));
    }

    fn deadline<D: timers::Policy<'d>>(
        &self,
        _: &Self::State,
        timers: &D,
        state: &mut D::State,
    ) -> Option<clock::Deadline<'d>> {
        D::controller(timers, state).and_then(|timer| timer.deadline())
    }

    fn begin<ID, M, P>(
        router: Pin<&mut R>,
        head: RetainedHead<<Self::Fields as section::Policy>::Block, Selected<Self::Fields>>,
        book: &mut task::raw::Requests<'d, R, 9>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, R::Task>,
        mode: &mut M,
        limits: server::Config,
        turn: &mut Turn<'_, '_, 'd, Id<'d, ID>>,
        conn: &mut machine::Connection<'d, ServerRole, Self::Fields, Shared<resident::State<'d>>>,
        key: stream::Key,
        boundary: Boundary,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
    where
        ID: Identity + 'd,
        R: task::raw::Cases<'d, ID>,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: Response<exchange::Id<Id<'d, ID>, stream::Key>>;
}

pub trait Service<'d, R>: Spec<'d, R> {
    fn close<E: event::Evidence, O: Copy>(
        &mut self,
        state: &mut Self::State,
        carrier: &mut machine::Connection<
            'd, ServerRole, Self::Fields, Shared<resident::State<'d>>, rules::RejectPush, E,
        >,
        owner: O,
    );
}

pub trait Timed<'d, R>: Spec<'d, R, Timing = timing::On> {
    fn deadline(&self, state: &Self::State) -> Option<clock::Deadline<'d>>;
}

impl<'d, R> Spec<'d, R> for ()
where
    R: app::Spec<'d>,
{
    type Failure = Infallible;
    type Fields = R::Plan;
    type Egress = R::Egress;
    type State = ();
    type Timing = timing::On;
    type Build = Infallible;

    fn layout(&self) -> Layout {
        Layout::new(0, 0)
    }

    fn state(&self, _: Capacity) -> Result<(), Self::Build> {
        Ok(())
    }

    fn is_request(_: &<Self::Fields as section::Policy>::Block) -> bool {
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
                ControlFlow::Break(()) => break,
                ControlFlow::Continue(event) => drop(event),
            }
        }
        Ok(events.finish())
    }

    fn activity(_: &()) -> schedule::Quiescence {
        schedule::Quiescence::Quiet
    }
}

impl<'d, R> Select<'d, R, R> for ()
where
    R: app::Spec<'d>,
{
    const ENABLED: bool = false;

    fn begin<ID, M, P>(
        router: Pin<&mut R>,
        head: RetainedHead<<Self::Fields as section::Policy>::Block, Selected<Self::Fields>>,
        book: &mut task::raw::Requests<'d, R, 9>,
        tasks: &mut registry::Table,
        index: &mut direct::Table<stream::Key, R::Task>,
        mode: &mut M,
        limits: server::Config,
        turn: &mut Turn<'_, '_, 'd, Id<'d, ID>>,
        conn: &mut machine::Connection<'d, ServerRole, Self::Fields, Shared<resident::State<'d>>>,
        key: stream::Key,
        boundary: Boundary,
        report: &mut P,
    ) -> Result<ControlFlow<numbers::ErrorCode>, conn::Error>
    where
        ID: Identity + 'd,
        R: task::raw::Cases<'d, ID>,
        M: life::Mode<Id<'d, ID>, stream::Key, Observer: timers::Transitions>,
        P: Response<exchange::Id<Id<'d, ID>, stream::Key>>,
    {
        R::begin(
            router,
            head,
            book,
            conn,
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
