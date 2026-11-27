//! Request-side ownership for one live gRPC call.

use std::mem;

use crate::{message, metadata, protocol::request, server::call::chunks};

pub(in crate::server) struct Input<'d> {
    pub(in crate::server) head: Option<request::Head>,
    pub(in crate::server) deframer: message::Deframer<'d>,
    pub(in crate::server) data: chunks::State,
    pub(in crate::server) trailers: metadata::Decoded,
}

pub enum Turn<'d> {
    Frame(message::Frame<'d>),
    Pending,
    Complete,
    Incomplete,
    Idle,
}

const _: () = {
    assert!(mem::size_of::<Turn<'static>>() <= mem::size_of::<(message::Frame<'static>, usize)>());
    assert!(mem::align_of::<Turn<'static>>() == mem::align_of::<message::Frame<'static>>());
};

impl<'d> Input<'d> {
    pub(in crate::server) fn new(head: Option<request::Head>, limit: usize) -> Self {
        Self {
            head,
            deframer: message::Deframer::new(limit),
            data: chunks::State::default(),
            trailers: metadata::Decoded::new(),
        }
    }
}
