pub mod chunked;
pub mod fixed;

use sark_core::body::{
    Buffer, Codec,
    admit::{Bound, Length},
    ingress,
};

pub(crate) enum Payload<'ranges, 'pages, 'd, C: Codec<'d>> {
    Empty,
    Inline(Bound<core::num::NonZero<usize>>),
    Chunked(chunked::Borrowed<'ranges>),
    Streamed(o3::mem::slot::Occupied<'pages, <C::Buffer as Buffer<'d>>::Ingress>),
    Discarded(usize),
}

impl<'d, C: Codec<'d>> Payload<'_, '_, 'd, C> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Inline(bound) => bound.declared().get(),
            Self::Discarded(len) => *len,
            Self::Chunked(body) => body.len(),
            Self::Streamed(body) => ingress::Ingress::<'d, C::Buffer>::retained_len(&**body),
        }
    }

    pub(crate) fn length(&self) -> Length {
        match self {
            Self::Empty => Length::Known(0),
            Self::Inline(bound) => Length::Known(bound.declared().get()),
            Self::Chunked(..) | Self::Streamed(..) | Self::Discarded(..) => Length::Unknown,
        }
    }
}

const _: () = {
    assert!(
        size_of::<Payload<'static, 'static, 'static, sark_core::body::Segmented>>()
            == 2 * size_of::<usize>()
    );
    assert!(core::mem::needs_drop::<
        Payload<'static, 'static, 'static, sark_core::body::Segmented>,
    >());
};
