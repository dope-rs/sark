pub mod chunked;
pub mod fixed;
pub mod ingress;
mod shape;

use sark_core::body::admit::Length;

pub use sark_core::body::Fragments;

pub enum Payload<'frame, 'd> {
    Inline(usize),
    Chunked(chunked::Borrowed<'frame>),
    Streamed(ingress::Finished<'frame, 'd>),
    Discarded(usize),
}

impl Payload<'_, '_> {
    pub fn len(&self) -> usize {
        match self {
            Self::Inline(len) | Self::Discarded(len) => *len,
            Self::Chunked(body) => body.len(),
            Self::Streamed(body) => body.len(),
        }
    }

    pub fn length(&self) -> Length {
        match self {
            Self::Inline(len) => Length::Known(*len),
            Self::Chunked(..) | Self::Streamed(..) | Self::Discarded(..) => Length::Unknown,
        }
    }
}

const _: () = {
    assert!(size_of::<Payload<'static, 'static>>() == 2 * size_of::<usize>());
    assert!(!core::mem::needs_drop::<Payload<'static, 'static>>());
};
