pub mod head;
pub(in crate::manifold::server) mod item;

use crate::{
    frame::ErrorCode,
    manifold::{requests, server::lane::Plan},
};
pub(in crate::manifold::server) fn cancelled<'d, X: Plan<'d, ID>, const ID: u8>(
    native: &mut head::Head<'_, '_, 'd, X, ID>,
    id: requests::Id,
) -> Result<bool, ErrorCode> {
    let Some(cancel) = native.h3.h3_mut().events().claim_cancel(id.stream_id()) else {
        return Ok(false);
    };
    native
        .h3
        .validate(native.conn)
        .map_err(|error| error.code())?;
    native
        .h3
        .ingress()
        .cancel(native.conn, cancel, native.life, native.handle)
        .map_err(|error| error.code())?;
    Ok(true)
}
