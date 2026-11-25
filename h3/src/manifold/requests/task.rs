use sark_http::payload::response::dispatch::chunk::Chunk;

use crate::conn::io::replies::Plan;
use crate::manifold::{encoder, requests::Id};

#[repr(u8)]
pub(in crate::manifold) enum Pending<'d, M: dope_quic::stream::release::Mode> {
    // Initial response readiness has not been reported.
    Future = FUTURE,
    // Initial readiness was reported; no output owner is waiting for admission.
    Body = BODY,
    Response(encoder::Pending<'d, M>) = RESPONSE,
    Chunk(Plan<Chunk<'d>>) = CHUNK,
    End = END,
}

pub(in crate::manifold) const FUTURE: u8 = 0;
pub(in crate::manifold) const BODY: u8 = 1;
pub(in crate::manifold) const RESPONSE: u8 = 2;
pub(in crate::manifold) const CHUNK: u8 = 3;
pub(in crate::manifold) const END: u8 = 4;

pub(in crate::manifold) struct Active<'d, T, M: dope_quic::stream::release::Mode> {
    pub(in crate::manifold) task: T,
    pub(in crate::manifold) pending: Pending<'d, M>,
}

pub(in crate::manifold) enum Dispatch<E> {
    Active { key: Id },
    Rejected { key: Id, error: E },
}
