use o3::buffer::hold;
use o3::depot::arena::slab;
use sark_core::http::field::metadata::block;

use crate::conn::machine::streams;
use core::ops::ControlFlow;

type Key = slab::raw::Packed<stream::Id, stream::Issuer>;

type InlineData = Option<ControlFlow<conn::DataBlock, streams::Inline>>;

pub mod conn;
pub mod flow;
pub mod frame;
pub mod hpack;
pub mod server;
pub mod stream;

/// Canonical H2 ingress owner policy.
/// Complete receive chunks share their owner unless its backing would retain
/// more than twice the logical bytes.
pub const INGRESS_RETENTION: hold::Policy = hold::Policy::new(1, 2);

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
#[derive(Debug)]
pub enum Endpoint {
    Client,
    Server,
}

impl Endpoint {
    pub const fn of<R: block::Initial>() -> Self {
        if R::REQUEST {
            Self::Server
        } else {
            Self::Client
        }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Endpoint>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Endpoint>() == core::mem::align_of::<bool>());
};
