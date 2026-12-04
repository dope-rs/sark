//! Static application binding for HTTP server carriers.

use std::{convert::Infallible, fmt::Debug};

use crate::{frame::numbers, stream};
use dope::core::driver::route::Identity;
use dope::manifold::network::{
    listener::{conn::Id, handler::failures},
    wire::{self, failure, open, terminal},
};
use o3::depot::capacity;
use sark_core::life::{self, exchange};

mod error;
pub mod raw;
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
