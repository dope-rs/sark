use crate::server::app;
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn::Ctx;
use dope::manifold::network::connection::egress::{self, exec};
use dope::net::link::egress::data;
use dope::manifold::network::wire;

use crate::{conn, server::runtime::output};

mod read;
mod turn;

pub(in crate::server) use read::{Drain, Read};
pub(in crate::server) use turn::Turn;

pub(in crate::server) fn pending<'d, ID, W, C, B, K: Copy, M: exec::Mode>(
    state: &mut C,
    connection: &mut Ctx<'_, '_, 'd, ID, W, B, K, M>,
    error: &impl Fault,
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
    protocol.ingress().is_blocked()
        && (!protocol.output().is_empty()
            || matches!(connection.pending_output(), egress::Pending::Present))
}

pub(in crate::server) trait Fault: From<conn::Error> {
    fn connection(&self) -> Option<&conn::Error>;
}

impl Fault for conn::Error {
    fn connection(&self) -> Option<&conn::Error> {
        Some(self)
    }
}

impl<E> Fault for app::Error<E> {
    fn connection(&self) -> Option<&conn::Error> {
        match self {
            Self::Connection(error) => Some(error),
            Self::Application(_) => None,
        }
    }
}
