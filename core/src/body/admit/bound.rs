use core::{fmt::Debug, num::NonZero};

use crate::body::admit;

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
    fn value(self) -> usize { self }
    fn exact(kind: Kind) -> bool { matches!(kind, Kind::Exact) }
}

impl Extent for NonZero<usize> {
    type Kind = ();
    fn value(self) -> usize { self.get() }
    fn exact(_: ()) -> bool { true }
}

#[derive(Debug)]
#[repr(C)]
pub(super) struct Bound<P, B: Extent = usize> {
    pub(super) value: B,
    pub(super) kind: B::Kind,
    pub(super) retention: admit::Retention,
    pub(super) phase: P,
}

impl<P, B: Extent> Bound<P, B> {
    pub(super) fn with_phase<Q>(self, phase: Q) -> Bound<Q, B> {
        Bound {
            kind: self.kind,
            value: self.value,
            retention: self.retention,
            phase,
        }
    }
}
