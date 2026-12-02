use core::{fmt::Debug, num::NonZero};

use crate::body;

#[derive(Clone, Copy, Debug)]
pub enum Kind {
    Exact,
    Limit,
}

mod sealed {
    pub trait Extent {}
    impl Extent for usize {}
    impl Extent for core::num::NonZero<usize> {}
}

pub trait Extent: sealed::Extent + Copy + Debug {
    type Kind: Copy + Debug;
    fn value(self) -> usize;
    fn exact(kind: Self::Kind) -> bool;
}

impl Extent for usize {
    type Kind = Kind;
    fn value(self) -> usize {
        self
    }
    fn exact(kind: Kind) -> bool {
        matches!(kind, Kind::Exact)
    }
}

impl Extent for NonZero<usize> {
    type Kind = ();
    fn value(self) -> usize {
        self.get()
    }
    fn exact(_: ()) -> bool {
        true
    }
}

#[derive(Debug)]
#[repr(C)]
pub struct Bound<B: Extent = usize> {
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
