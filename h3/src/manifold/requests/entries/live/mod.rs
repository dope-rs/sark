pub(in crate::manifold) mod raw;

use core::marker::PhantomData;
use sark_core::body::credit;

use crate::manifold::{
    Phase,
    requests::{
        self,
        entries::{Slot, State},
    },
};

pub struct Input<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    O: credit::Origin,
    const ID: u8,
> {
    live: Live<'a, 'd, A, M, ID>,
    slot: *mut Slot<'d, A, M, ID>,
    origin: PhantomData<fn(O) -> O>,
}

#[repr(transparent)]
pub(in crate::manifold::requests) struct Live<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> {
    pub(super) entry: State<'a, 'd, A, M, ID>,
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Live<'a, 'd, A, M, ID>
{
    pub(in crate::manifold::requests) fn id(&self) -> requests::Id {
        let slot = self.entry.get();
        requests::Id::from_entry(slot.identity, self.entry.key())
    }

    pub(in crate::manifold::requests) fn phase(&self) -> Phase {
        self.entry.get().entry.phase()
    }
}
