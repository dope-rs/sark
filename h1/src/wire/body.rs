use std::{collections, mem, num::NonZero};

use o3::mem::slot;
use sark_core::body::{
    Segmented,
    admit::{Bound, Length},
    flow, ingress,
};
use sark_http::h1::chunk;

#[derive(Clone, Copy)]
pub struct Complete {
    pub consumed: usize,
    pub body_len: usize,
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
    Inline(Bound<NonZero<usize>>),
    Chunked(crate::wire::raw::Borrowed<'ranges>),
    Streamed(slot::Occupied<'pages, <C::Buffer as flow::raw::Buffer<'d>>::Ingress>),
    Discarded(usize),
}

impl<'d, C: flow::raw::Codec<'d>> Payload<'_, '_, 'd, C> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Inline(bound) => bound.declared().get(),
            Self::Discarded(len) => *len,
            Self::Chunked(body) => body.len(),
            Self::Streamed(body) => flow::raw::Ingress::<'d, C::Buffer>::retained_len(&**body),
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
    assert!(size_of::<Payload<'static, 'static, 'static, Segmented>>() == 2 * size_of::<usize>());
    assert!(mem::needs_drop::<
        Payload<'static, 'static, 'static, Segmented>,
    >());
};
