use core::num::NonZero;

use crate::body::{self, admit};

#[derive(Debug)]
#[repr(C)]
pub struct Bound<B: admit::Extent = usize> {
    pub(super) value: B,
    pub(super) kind: B::Kind,
}

impl Bound<NonZero<usize>> {
    pub fn try_fixed(declared: NonZero<usize>, limit: usize) -> Result<Self, body::Error> {
        if declared.get() > limit {
            return Err(body::Error::TooLarge {
                actual: declared.get(),
                limit,
            });
        }
        Ok(Self {
            value: declared,
            kind: (),
        })
    }

    pub const fn declared(&self) -> NonZero<usize> {
        self.value
    }
}
