mod advance;
mod bound;
mod error;
mod plan;
mod start;
mod track;

pub(in crate::body) use advance::Advance;
use bound::Kind;
pub use bound::{Bound, Extent};
pub use error::Error;
pub use plan::Plan;
pub use start::{Empty, Start};
pub use track::Track;

/// Whether framing must retain request payload bytes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Retention {
    Retained,
    Discarded,
}

/// Whether the complete logical body length was present in the request head.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Length {
    Known(usize),
    Unknown,
}

impl Length {
    pub const fn from_option(value: Option<usize>) -> Self {
        match value {
            Some(value) => Self::Known(value),
            None => Self::Unknown,
        }
    }
}

const _: () = assert!(core::mem::size_of::<Length>() == 2 * core::mem::size_of::<usize>());

/// Input may still advance the admitted logical length.
#[derive(Clone, Copy, Debug)]
pub struct Open;

/// Input ended and its logical length satisfies the admitted bound.
#[derive(Clone, Copy, Debug)]
pub struct Finished;

#[derive(Clone, Copy, Debug)]
pub struct Buffered;
mod phase {
    pub trait Sealed {}
    impl Sealed for super::Open {}
    impl Sealed for super::Finished {}
    impl Sealed for super::Buffered {}
}
pub trait Phase: phase::Sealed + Copy {
    type Storage<'d, C: crate::body::Codec<'d>, I: Copy, R: Copy>;
    type Track<B: Extent>;
    fn len<B: Extent>(track: &Self::Track<B>) -> usize;
}
impl Phase for Open {
    type Storage<'d, C: crate::body::Codec<'d>, I: Copy, R: Copy> = C::Open<I, R>;
    type Track<B: Extent> = Track<Self, B>;
    fn len<B: Extent>(track: &Self::Track<B>) -> usize {
        track.len()
    }
}
impl Phase for Finished {
    type Storage<'d, C: crate::body::Codec<'d>, I: Copy, R: Copy> = C::Finished<I, R>;
    type Track<B: Extent> = usize;
    fn len<B: Extent>(track: &usize) -> usize {
        *track
    }
}
impl Phase for Buffered {
    type Storage<'d, C: crate::body::Codec<'d>, I: Copy, R: Copy> =
        <C::Buffer as crate::body::Buffer<'d>>::Storage<I, R>;
    type Track<B: Extent> = usize;
    fn len<B: Extent>(track: &usize) -> usize {
        *track
    }
}
