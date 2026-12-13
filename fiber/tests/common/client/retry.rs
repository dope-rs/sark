use dope_test::harness::{
    GUARD,
    peer::{Error, TcpAcceptor},
};
use sark::client::protocol::retry::Policy;
use std::num::NonZero;

use crate::common::client::runtime::peer;

#[derive(Clone, Copy)]
pub enum Post<'a> {
    Disconnect,
    Timeout,
    Reply(&'a [u8]),
}

impl Post<'_> {
    pub fn serve(self, acceptor: &mut TcpAcceptor<'_>) -> Result<(), peer::Error> {
        let accepted = acceptor.accept_for(GUARD)?.ok_or(Error::TimedOut)?;
        accepted.read_wait(Some(GUARD))?;
        accepted.write_wait(Some(GUARD))?;
        accepted.set_nodelay(true)?;
        let mut conn = peer::Conn::new(&accepted);
        assert!(
            conn.try_request()?
                .ok_or(peer::Error::UnexpectedEof)?
                .is_effect()
        );
        match self {
            Self::Disconnect => peer::Conn::shutdown(&accepted)?,
            Self::Timeout => {
                conn.closed()?;
                return peer::Conn::shutdown(&accepted).map_err(peer::Error::Io);
            }
            Self::Reply(wire) => conn.write_all(wire)?,
        }
        conn.closed()
    }
}

pub const AGGRESSIVE: Policy = Policy {
    idempotent_attempts: NonZero::<u8>::MIN.saturating_add(7),
    non_idempotent_attempts: NonZero::<u8>::MIN.saturating_add(7),
    reconnect_on_stale_non_idempotent: true,
};

pub const INVALID_GZIP: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 3\r\nConnection: close\r\n\r\nbad";

pub const MISSING_LOCATION: &[u8] =
    b"HTTP/1.1 302 Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
