use std::convert::Infallible;

use crate::payload::response::{Encode, bounded, exact};

/// Deferred declarations are measured only if the transport accepts a body.
pub trait Source<const EXACT: bool>: Encode {
    type Error: Into<exact::Overflow>;

    fn try_limit(&self) -> Result<usize, Self::Error>;
}

impl<B: exact::TryBody> Source<true> for B {
    type Error = exact::Overflow;

    fn try_limit(&self) -> Result<usize, Self::Error> {
        self.try_len()
    }
}

impl<B: bounded::Body> Source<false> for B {
    type Error = Infallible;

    fn try_limit(&self) -> Result<usize, Self::Error> {
        Ok(self.max_len())
    }
}
