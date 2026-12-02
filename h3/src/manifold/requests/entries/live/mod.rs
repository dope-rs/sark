pub(in crate::manifold) mod raw;

use core::marker::PhantomData;
use sark_core::body::credit;

use crate::manifold::{
    requests::entries::{Occupied, Slot},
    server,
};
use dope_quic::stream::release;

pub struct Input<
    'a,
    'd,
    A: server::Application<'d, ID>,
    M: release::Mode,
    O: credit::Origin,
    const ID: u8,
> {
    pub(in crate::manifold::requests::entries) live: Occupied<'a, 'd, A, M, ID>,
    pub(in crate::manifold::requests::entries) slot: *mut Slot<'d, A, M, ID>,
    pub(in crate::manifold::requests::entries) origin: PhantomData<fn(O) -> O>,
}
