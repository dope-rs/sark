pub mod head;
pub(in crate::manifold::server) mod item;

use crate::{
    conn::io::ingress::schedule::Status,
    frame::ErrorCode,
    manifold::{requests, server},
};
use dope_quic::{
    conn::id,
    stream::{Recv, release},
    wire::stream,
};
use sark_core::life;

pub(in crate::manifold::server) fn cancelled<'d, A, O, D, B, const ID: u8>(
    native: &mut head::Head<'_, '_, 'd, A, O, D, B, ID>,
    id: requests::Id,
) -> Result<bool, ErrorCode>
where
    A: server::raw::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>,
    O::Retention: release::Mode,
    B: Recv,
{
    let id = id.stream_id();
    if !Status::new(native.h3.h3()).has_cancel(Some(id)) {
        return Ok(false);
    }
    native
        .h3
        .validate(native.conn)
        .map_err(|error| error.code())?;
    native
        .h3
        .ingress()
        .cancel(native.conn, id, native.life, native.handle)
        .map_err(|error| error.code())?;
    Ok(true)
}
