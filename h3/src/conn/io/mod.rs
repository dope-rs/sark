mod control;
mod events;
pub mod ingress;
mod prepared;
pub use prepared::Prepared;
pub mod replies;
pub(crate) mod sealed;
mod send;
pub(crate) mod write;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Resume {
    Idle,
    Ready,
}

/// Result of one bounded protocol step.
#[derive(Clone, Copy, PartialEq, Eq)]
#[must_use = "pending protocol work must be driven again"]
pub enum Step<T> {
    /// One semantic item was transferred to the caller.
    Item(T),
    /// Work progressed or remains queued, but no item is available yet.
    More,
    /// Neither an item nor resumable protocol work remains.
    Idle,
}

pub use control::Control;
use dope_quic::wire::stream::Id;
pub use events::Events;
pub use ingress::receive::Receive;
use o3::buffer::{hold, storage};
use sark_core::manifold::stream::Boundary;
use sark_http::{
    field,
    field::metadata::{block, section::rules},
};
pub use send::Send;

use crate::{conn, stream};

type Heads<T, const N: usize> = [(stream::Target, T); N];

/// One checked stream retained together with its exclusive connection loan.
pub struct Stream<
    'a,
    'd,
    P: rules::Policy = rules::RetainRaw,
    A: rules::Push = rules::RejectPush,
    H: block::Initial = block::Response,
> {
    conn: &'a mut conn::Connection<'d, P, A, H>,
    target: stream::Target,
}

impl<P: rules::Policy, A: rules::Push, H: block::Initial> Stream<'_, '_, P, A, H> {
    pub const fn stream_id(&self) -> Id {
        self.target.stream_id()
    }

    pub fn headers<S: field::Source>(
        &mut self,
        fields: S,
        boundary: Boundary,
    ) -> Result<hold::Charge, conn::Error> {
        Send::new(self.conn).headers(self.target, fields, boundary)
    }

    pub fn data(&mut self, data: &[u8], boundary: Boundary) -> Result<(), conn::Error> {
        Send::new(self.conn).data(self.target, data, boundary)
    }

    pub fn owned(&mut self, data: Vec<u8>, boundary: Boundary) -> Result<(), conn::Error> {
        Send::new(self.conn).owned(self.target, data, boundary)
    }

    pub fn shared(&mut self, data: storage::Shared, boundary: Boundary) -> Result<(), conn::Error> {
        Send::new(self.conn).shared(self.target, data, boundary)
    }

    pub fn promise<S: field::Source>(
        &mut self,
        push_id: u64,
        fields: S,
    ) -> Result<hold::Charge, conn::Error> {
        Send::new(self.conn).promise(self.target, push_id, fields)
    }
}

const _: () = assert!(size_of::<Stream<'static, 'static>>() == 3 * size_of::<usize>());
