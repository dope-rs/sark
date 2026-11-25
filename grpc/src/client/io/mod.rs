use dope::manifold::network::connection::egress::reserve::exact;
use sark_core::manifold::client::io;

pub enum Flush {
    Written,
    Exhausted,
    Saturated,
    Empty,
}

pub enum Failure {
    Prepare(io::Error),
    Payload(io::Failure),
    Reserve(exact::Failure),
    Drive(crate::Status),
}

