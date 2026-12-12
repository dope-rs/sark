mod overflow;

pub use overflow::Overflow;

use crate::payload::response::{Encode, encoded};
use o3::mem::Rejected;
use std::convert::Infallible;

impl Body for Infallible {
    fn encoded_len(&self) -> usize {
        match *self {}
    }
}

pub trait Body: Encode {
    fn encoded_len(&self) -> usize;
}

/// An encoder whose size must be admitted before transport output is prepared.
pub trait TryBody: Encode {
    fn try_prepare(self) -> Result<impl encoded::raw::Prepared, Rejected<Self, Overflow>>;
}

impl<B: Body> TryBody for B {
    fn try_prepare(self) -> Result<impl encoded::raw::Prepared, Rejected<Self, Overflow>> {
        Ok((self.encoded_len(), self))
    }
}
