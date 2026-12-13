use std::{convert::Infallible, fmt};

use dope_manifold::network::conn;
use o3::buffer::hold;

use crate::{life::exchange, manifold::deadline};

mod sink;

pub use sink::Sink;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope<C, S> {
    Construction,
    Connection(C),
    Exchange(exchange::Id<C, S>),
}

#[derive(Debug)]
pub enum Cause<'a, P, A: ?Sized> {
    Deadline(deadline::Phase),
    Protocol(&'a P),
    External(&'a A),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Close {
    pub reason: conn::Cause,
    pub exchanges: u32,
    pub credit: usize,
    pub owners: hold::Charge,
}

#[derive(Debug)]
pub enum Event<'a, C, S, P, A: ?Sized> {
    Failure(Scope<C, S>, Cause<'a, P, A>),
    Closed(C, Close),
}

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Default)]
pub struct On<T>(pub T);

pub trait Report<C, S, P> {
    type Sink: Sink<C, S, P>;

    fn sink(&mut self) -> Option<&mut Self::Sink>;

    fn protocol(&mut self, scope: Scope<C, S>, cause: &P) {
        if let Some(sink) = self.sink() {
            sink.report::<Infallible>(Event::Failure(scope, Cause::Protocol(cause)));
        }
    }

    fn external<A: fmt::Debug + ?Sized>(&mut self, scope: Scope<C, S>, cause: &A) {
        if let Some(sink) = self.sink() {
            sink.report(Event::Failure(scope, Cause::External(cause)));
        }
    }
}

impl<C, S, P> Report<C, S, P> for () {
    type Sink = Infallible;

    fn sink(&mut self) -> Option<&mut Infallible> {
        None
    }
}

impl<C, S, P, T: Sink<C, S, P>> Report<C, S, P> for On<T> {
    type Sink = T;

    fn sink(&mut self) -> Option<&mut T> {
        Some(&mut self.0)
    }
}
