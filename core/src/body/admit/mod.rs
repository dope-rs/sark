mod advance;
mod bound;
mod error;
mod plan;
mod start;
mod track;

pub(in crate::body) use advance::Advance;
use bound::{Bound, Kind};
pub use bound::Extent;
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

mod phase {
    pub trait Sealed {}
    impl Sealed for super::Open {}
    impl Sealed for super::Finished {}
}

pub trait Phase: phase::Sealed + Copy {
    type End: Copy;
    type Wait: Copy;
    type Contiguous<'d>;
    type Track<B: Extent>;

    const BOUNDARY: core::ops::ControlFlow<Self::End, Self::Wait>;

    fn len<B: Extent>(track: &Self::Track<B>) -> usize;

    /// # Safety
    /// The root owns both codec layouts at this exact destination.
    unsafe fn seeded_at<'a, 'd, C: crate::body::Codec<'d>>(
        owner: o3::mem::slot::Occupied<'a, C::State<Open>>,
        output: *mut core::mem::MaybeUninit<C::State<Self>>,
    ) -> o3::mem::slot::Occupied<'a, C::State<Self>>;

    fn contiguous<'d>(
        state: &mut Self::Contiguous<'d>,
        budget: core::num::NonZero<usize>,
        original_parts: &o3::buffer::segments::Count,
    ) -> core::task::Poll<Result<
        core::ops::ControlFlow<(Self::End, o3::buffer::resident::Shared<'d>), Self::Wait>,
        o3::buffer::storage::AllocError,
    >>;
}
