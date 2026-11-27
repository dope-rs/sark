use sark_http::payload::response::dispatch::chunk::Chunk;

use crate::conn::io::replies::Plan;
use crate::manifold::encoder;

#[repr(u8)]
pub(in crate::manifold) enum Pending<R = (), C = ()> {
    // Initial response readiness has not been reported.
    Future,
    // Initial readiness was reported; no output owner is waiting for admission.
    Body,
    Response(R),
    Chunk(C),
    End,
}

pub(in crate::manifold) type Storage<'d, M> = Pending<encoder::Pending<'d, M>, Plan<Chunk<'d>>>;

// The unit specialization publishes only the repr(u8) leading discriminant.
const _: [(); 1] = [(); std::mem::size_of::<Pending>()];
const _: [(); 1] = [(); std::mem::align_of::<Pending>()];

pub(in crate::manifold) struct Active<'d, T, M: dope_quic::stream::release::Mode> {
    pub(in crate::manifold) task: T,
    pub(in crate::manifold) pending: Storage<'d, M>,
}

