use crate::server::app;
use dope::core::driver::route::Identity;
use dope::manifold::network::connection::egress::{self, exec};
use dope::manifold::network::listener::conn::Ctx;
use dope::manifold::network::wire;
use dope::net::link::egress::data;

use crate::{conn, server::runtime::output};

mod read;
mod turn;

pub use read::{Calls, Drain, Event, Read};
pub(in crate::server) use turn::Turn;

pub(in crate::server) fn pending<'d, ID, W, C, B, K: Copy, M: exec::Mode, F>(
    state: &mut C,
    connection: &mut Ctx<'_, '_, 'd, ID, W, B, K, M>,
    error: &app::Error<F>,
) -> bool
where
    ID: Identity,
    W: wire::Spec + 'd,
    C: output::State<'d>,
    B: data::raw::Payload<'d>,
{
    if !error.connection().is_some_and(conn::Error::is_pressure) || connection.is_closing() {
        return false;
    }
    let protocol = state.protocol();
    protocol.is_blocked()
        && (protocol.queued() != 0
            || matches!(connection.pending_output(), egress::Pending::Present))
}
