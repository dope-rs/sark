use dope::{core::driver::route, manifold::network::datagram::send};
use dope_quic::{conn::id, stream::release, wire::stream::Id};
use sark_core::life::{self, endpoint, mode, session::report::Report};

use crate::{conn, manifold::server::failure};

pub trait Mode<'d, const ID: u8>:
    life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention: release::Mode>
    + endpoint::Mode<id::Domain<id::Driver<'d>, ID>, send::Owner<'d, route::KeyTag<ID>>>
    + Report<id::Handle<id::Driver<'d>, ID>, Id, conn::Error>
    + failure::Packet
    + Sized
{
}

impl<'d, const ID: u8, O> Mode<'d, ID> for mode::Disabled<O> where
    O: Report<id::Handle<id::Driver<'d>, ID>, Id, conn::Error> + failure::Packet
{
}

impl<'d, const ID: u8, O> Mode<'d, ID> for mode::Observed<O> where
    O: life::Observer<id::Handle<id::Driver<'d>, ID>, Id>
        + endpoint::Observer<id::Domain<id::Driver<'d>, ID>, send::Owner<'d, route::KeyTag<ID>>>
        + Report<id::Handle<id::Driver<'d>, ID>, Id, conn::Error>
        + failure::Packet
{
}
