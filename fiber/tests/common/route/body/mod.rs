use crate::common::support::Reply;

#[sark_fiber::handler]
pub(crate) fn ping() -> Reply {
    Reply::ok(b"pong".to_vec())
}

pub mod discard;
pub mod stream;

pub mod length;

pub mod retained;

pub mod tunnels;
