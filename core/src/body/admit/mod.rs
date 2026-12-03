use crate::body::{self, flow};
use core::{fmt::Debug, num::NonZero};
mod advance;
mod bound;
mod error;
mod plan;
mod start;
mod track;

pub(in crate::body) use advance::Advance;
pub use bound::Bound;
pub use error::Error;
pub use plan::Plan;
pub use start::Start;
pub use track::Track;

pub trait Extent: body::Seal + Copy + Debug {
    type Kind: Copy + Debug;
    fn value(self) -> usize;
    fn is_exact(kind: Self::Kind) -> bool;
}

impl Extent for usize {
    type Kind = bool;
    fn value(self) -> usize {
        self
    }
    fn is_exact(kind: bool) -> bool {
        kind
    }
}

impl Extent for NonZero<usize> {
    type Kind = ();
    fn value(self) -> usize {
        self.get()
    }
    fn is_exact(_: ()) -> bool {
        true
    }
}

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
pub struct Empty(());

#[derive(Clone, Copy, Debug)]
pub struct Buffered;
pub trait Phase: Copy {
    type Storage<'d, C: flow::raw::Codec<'d>, I: Copy, R: Copy>;
    type Track<B: Extent>: AsRef<usize>;
}
impl Phase for Open {
    type Storage<'d, C: flow::raw::Codec<'d>, I: Copy, R: Copy> = C::Open<I, R>;
    type Track<B: Extent> = Track<Self, B>;
}
impl Phase for Finished {
    type Storage<'d, C: flow::raw::Codec<'d>, I: Copy, R: Copy> = C::Finished<I, R>;
    type Track<B: Extent> = crate::body::Len;
}
impl Phase for Buffered {
    type Storage<'d, C: flow::raw::Codec<'d>, I: Copy, R: Copy> =
        <C::Buffer as flow::raw::Buffer<'d>>::Storage<I, R>;
    type Track<B: Extent> = crate::body::Len;
}
