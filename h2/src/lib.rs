use o3::buffer::hold;
use sark_http::field::metadata::block;

pub mod client;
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
    pub const fn of<R: Role>() -> Self {
        if R::REQUEST {
            Self::Server
        } else {
            Self::Client
        }
    }
}

pub trait Role: block::Initial {}

impl Role for block::Plan {}
impl Role for block::Response {}

pub use block::{Plan as ServerRole, Response as ClientRole};

const _: () = {
    assert!(core::mem::size_of::<Endpoint>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Endpoint>() == core::mem::align_of::<bool>());
};
