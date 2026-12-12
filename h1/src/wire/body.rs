use std::{collections, mem, num::NonZero, ptr::NonNull};

use o3::mem::slot;
use sark_core::body::{
    Segmented,
    admit::{Bound, Length},
    flow, ingress,
};
use sark_http::h1::chunk;

pub struct Limit {
    maximum: usize,
    chunk: chunk::Limit,
}

impl Limit {
    pub const fn new(maximum: usize, bodyless: bool) -> Self {
        let chunk = if bodyless {
            chunk::Limit::NO_CONTENT
        } else {
            chunk::Limit::with_body(maximum)
        };
        Self { maximum, chunk }
    }

    pub(crate) const fn maximum(&self) -> usize {
        self.maximum
    }

    pub const fn chunked(&self) -> &chunk::Limit {
        &self.chunk
    }
}

#[derive(Clone, Copy)]
pub struct Complete {
    pub(crate) consumed: usize,
    pub(crate) body_len: usize,
}

#[derive(Debug)]
pub enum Decode {
    Wire(chunk::Error),
    Range {
        start: usize,
        end: usize,
        maximum: usize,
    },
    Framing,
    Ingress(ingress::Error),
    Reserve(collections::TryReserveError),
}

impl From<ingress::Error> for Decode {
    fn from(error: ingress::Error) -> Self {
        Self::Ingress(error)
    }
}

pub(crate) enum Payload<'ranges, 'pages, 'd, C: flow::raw::Codec<'d>> {
    Empty,
    Inline(Bound<NonZero<usize>>, NonNull<u8>),
    Chunked(crate::wire::raw::Borrowed<'ranges>),
    Streamed(
        slot::Occupied<'pages, <C::Buffer as flow::raw::Buffer<'d>>::Ingress>,
        usize,
    ),
    Discarded(usize),
}

impl<'d, C: flow::raw::Codec<'d>> Payload<'_, '_, 'd, C> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Inline(bound, _) => bound.declared().get(),
            Self::Discarded(len) => *len,
            Self::Chunked(body) => body.len(),
            Self::Streamed(_, len) => *len,
        }
    }

    pub(crate) fn length(&self) -> Length {
        match self {
            Self::Empty => Length::Known(0),
            Self::Inline(bound, _) => Length::Known(bound.declared().get()),
            Self::Chunked(..) | Self::Streamed(..) | Self::Discarded(..) => Length::Unknown,
        }
    }
}

const _: () = {
    assert!(size_of::<Payload<'static, 'static, 'static, Segmented>>() == 3 * size_of::<usize>());
    assert!(mem::needs_drop::<
        Payload<'static, 'static, 'static, Segmented>,
    >());
};
