pub mod chunked;
pub mod fixed;

use sark_core::body::{Codec, admit::Length, ingress};

pub enum Payload<'ranges, 'pages, 'd, C: Codec<'d>> {
    Inline(usize),
    Chunked(chunked::Borrowed<'ranges>),
    Streamed(ingress::Finished<'pages, 'd, C::Buffer>),
    Discarded(usize),
}

impl<'d, C: Codec<'d>> Payload<'_, '_, 'd, C> {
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
    assert!(size_of::<Payload<'static, 'static, 'static, sark_core::body::Segmented>>() == 2 * size_of::<usize>());
    assert!(!core::mem::needs_drop::<Payload<'static, 'static, 'static, sark_core::body::Segmented>>());
};
