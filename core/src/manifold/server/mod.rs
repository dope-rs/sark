//! Static HTTP server carrier boundary.

use crate::{
    life::session,
    manifold::{self, client::event::Reset, schedule, stream},
};

pub mod drain;
mod event;
pub mod timing;

pub use event::Event;

/// One protocol-native HTTP server connection.
pub trait Connection<'d> {
    type Owner: session::Storage;
    type Key: manifold::raw::Key;
    type Block: schedule::Block;
    type Message: stream::Message<Key = Self::Key>;
    type Fields;
    type Selection;
    type Data;
    type Retired;
    type Ready<'a>: drain::Ready<Item = Event<'d, Self>>
    where
        Self: 'a;

    fn has_event(&mut self) -> bool;

    fn ready(&mut self) -> Option<Self::Ready<'_>>;

    fn poll_wake(&mut self) -> Option<schedule::Wake<Self::Key>>;

    fn reset(&mut self, stream: Self::Key, reason: Reset);

    fn fail(&mut self);
}
