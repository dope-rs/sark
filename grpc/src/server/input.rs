use crate::message;
use sark_core::manifold::stream::Boundary;

pub struct Input<'d, T = ()> {
    pub(in crate::server) deframer: message::Deframer<'d>,
    pub(in crate::server) charge: usize,
    pub(in crate::server) boundary: Boundary,
    pub trailers: T,
}

pub enum Turn {
    Idle,
    Pending,
    Complete,
}
