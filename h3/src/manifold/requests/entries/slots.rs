use entries::status;
use o3::depot::queue::links;
use sark_http::payload::response::{Method, status::Code};

use crate::manifold::{
    Phase, encoder, requests,
    requests::{duplex, entries},
};

/// Allocation-free state of one resident HTTP/3 request.
#[repr(u8)]
pub(in crate::manifold) enum Entry<I = (), C = (), D = (), T = (), R = (), B = ()> {
    Reserved,
    Incoming(I),
    Responding(C),
    Duplex(D),
    Active(T),
    Streaming(T),
    Initial(R, T),
    Chunk(B, T),
    Finishing,
    Response(R),
    Closing(R),
    Stopped,
}

pub(in crate::manifold::requests) type Storage<'d, A, M, const ID: u8> = Entry<
    <A as crate::manifold::server::Application<'d, ID>>::Incoming,
    Code,
    duplex::State<'d, <A as sark_core::duplex::Application<'d>>::Duplex>,
    <A as crate::manifold::server::Application<'d, ID>>::Task,
    encoder::Pending<'d, M>,
    crate::conn::io::replies::Plan<sark_http::payload::response::dispatch::chunk::Chunk<'d>>,
>;

// The unit specialization publishes only the repr(u8) leading discriminant.
const _: [(); 1] = [(); std::mem::size_of::<Entry>()];
const _: [(); 1] = [(); std::mem::align_of::<Entry>()];

impl<I, C, D, T, R, B> Entry<I, C, D, T, R, B> {
    pub(in crate::manifold::requests) const fn phase(&self) -> Phase {
        match self {
            Self::Reserved => Phase::Reserved,
            Self::Incoming(_) => Phase::Incoming,
            Self::Responding(_) | Self::Response(_) | Self::Closing(_) => Phase::Responding,
            Self::Duplex(_) => Phase::Duplex,
            Self::Active(_)
            | Self::Streaming(_)
            | Self::Initial(..)
            | Self::Chunk(..)
            | Self::Finishing => Phase::Active,
            Self::Stopped => Phase::Stopped,
        }
    }
}

pub(in crate::manifold::requests) struct Slot<
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> {
    pub(super) identity: requests::Identity,
    pub(super) finished: bool,
    pub(super) method: Method,
    pub(super) queue: status::Queue,
    pub(in crate::manifold::requests) entry: Storage<'d, A, M, ID>,
    pub(super) ready: links::Hook,
}

impl<
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Slot<'d, A, M, ID>
{
    pub(super) fn new(
        identity: requests::Identity,
        index: links::Index,
        entry: Storage<'d, A, M, ID>,
    ) -> Self {
        Self {
            identity,
            finished: false,
            method: Method::Other,
            queue: status::Queue::Idle,
            entry,
            ready: links::Hook::new(index),
        }
    }
}
