//! Listener deadline root synchronized with one H2 connection.

use dope::core::driver::route::Identity;
use dope::core::driver::schedule::clock;
use dope::manifold::network::listener::conn;
use dope::manifold::network::listener::conn::deadline;
use dope::net::link::egress::data;
use dope::manifold::network::connection::egress::exec;
use dope::manifold::network::wire;

pub(crate) fn try_sync<'d, ID: Identity, W, B, K: Copy, M: exec::Mode>(
    deadline: Option<clock::Deadline<'d>>,
    conn: &mut conn::Ctx<'_, '_, 'd, ID, W, B, K, M>,
) -> Result<(), deadline::Error>
where
    W: wire::Spec + 'd,
    B: data::raw::Payload<'d>,
{
    let Some(deadline) = deadline else {
        conn.cancel_deadline();
        return Ok(());
    };
    conn.try_arm_deadline(deadline)
}
