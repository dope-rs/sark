use std::convert::Infallible;

use crate::payload::response::{bounded, exact};
use o3::mem::Rejected;

pub mod raw;

/// Deferred declarations are measured only if the transport accepts a body.
pub trait Source<const EXACT: bool>: Sized {
    type Error: Into<exact::Overflow>;
    const MAX_LEN: usize = usize::MAX;

    fn try_prepare(self) -> Result<impl raw::Prepared, Rejected<Self, Self::Error>>;
}

impl<B: exact::TryBody> Source<true> for B {
    type Error = exact::Overflow;
    const MAX_LEN: usize = B::MAX_LEN;

    fn try_prepare(self) -> Result<impl raw::Prepared, Rejected<Self, Self::Error>> {
        exact::TryBody::try_prepare(self)
    }
}

impl<B: bounded::Body> Source<false> for B {
    type Error = Infallible;

    fn try_prepare(self) -> Result<impl raw::Prepared, Rejected<Self, Self::Error>> {
        Ok(bounded::Body::prepare(self))
    }
}
