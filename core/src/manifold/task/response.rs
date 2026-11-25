use std::convert::Infallible;

use o3::mem::slot;
use sark_http::{
    payload::response::dispatch::{self, Never, Transaction},
    request::Id,
};
use crate::{life, route::Reject};

pub trait Completion<'d>: Sized {
    fn consume<W: Transaction<'d, 'd, Stream = Never>>(
        self,
        writer: W,
    ) -> (W::Done, life::Outcome);
}

impl<'d> Completion<'d> for Infallible {
    fn consume<W: Transaction<'d, 'd, Stream = Never>>(
        self,
        _: W,
    ) -> (W::Done, life::Outcome) {
        match self {}
    }
}

/// Consumes one queued response into its protocol and stream destinations.
pub trait Destination<'d>: Sized {
    type Done;

    fn consume<'s, D, V, E>(
        self,
        id: Id<'d>,
        value: Result<V, E>,
        stream: slot::Vacant<'s, V::Stream>,
    ) -> (Self::Done, Option<slot::Occupied<'s, V::Stream>>)
    where
        V: dispatch::Response<'d, 'd, D>,
        E: Into<Reject>;
}

/// The actual destination of a fixed or streaming response.
pub trait StreamSlot {
    type Stream;
    type Owner;

    fn insert(self, source: Option<Self::Stream>) -> Self::Owner;
}

impl StreamSlot for () {
    type Stream = Never;
    type Owner = ();

    fn insert(self, source: Option<Never>) {
        match source {
            None => {}
            Some(never) => match never {},
        }
    }
}

impl<'a, S> StreamSlot for slot::Vacant<'a, S> {
    type Stream = S;
    type Owner = Option<slot::Occupied<'a, S>>;

    fn insert(self, source: Option<S>) -> Self::Owner {
        source.map(|source| self.insert(source))
    }
}

pub enum State {
    Complete(life::Outcome),
    Streaming,
}

pub enum Access<T> {
    /// No live stream source exists for this task.
    Absent,
    /// The stream exists but has no held value for this operation.
    Active,
    Ready(T),
}
