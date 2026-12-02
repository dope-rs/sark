use dope::{core::driver::route, manifold::network::datagram::send};
use dope_quic::{conn::id, wire::stream::Id};
use sark_core::life::{self, endpoint, mode};

use crate::manifold::server::failure;

pub trait Mode<'d, const ID: u8>:
    life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention: dope_quic::stream::release::Mode>
    + endpoint::Mode<id::Domain<id::Driver<'d>, ID>, send::Owner<'d, route::KeyTag<ID>>>
    + failure::Sink<id::Handle<id::Driver<'d>, ID>>
    + failure::Packet
    + Sized
{
}

impl<'d, const ID: u8, O> Mode<'d, ID> for failure::Quiet<O> where
    O: failure::Sink<id::Handle<id::Driver<'d>, ID>> + failure::Packet
{
}

impl<'d, const ID: u8, O> Mode<'d, ID> for mode::Observed<O> where
    O: life::Observer<id::Handle<id::Driver<'d>, ID>, Id>
        + endpoint::Observer<id::Domain<id::Driver<'d>, ID>, send::Owner<'d, route::KeyTag<ID>>>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>
        + failure::Packet
{
}
