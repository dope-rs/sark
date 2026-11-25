use core::convert::Infallible;

use crate::decode::dispatch::Destination;

use super::Encoded;

pub trait Stop<'d, E: Destination<'d>> {
    fn into_result(self) -> Encoded<'d, E>;
}

impl<'d, E: Destination<'d>> Stop<'d, E> for Infallible {
    fn into_result(self) -> Encoded<'d, E> {
        match self {}
    }
}

impl<'d, E: Destination<'d>> Stop<'d, E> for Encoded<'d, E> {
    fn into_result(self) -> Encoded<'d, E> {
        self
    }
}
