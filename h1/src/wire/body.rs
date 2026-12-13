use crate::wire::read::Borrowed;
use std::{collections, mem, num::NonZero};

use o3::{
    buffer::hold::{self, ranges},
    mem::Rejected,
};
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
    Ranges(ranges::Error),
    Ingress(ingress::Error),
    Reserve(collections::TryReserveError),
}

impl From<ingress::Error> for Decode {
    fn from(error: ingress::Error) -> Self {
        Self::Ingress(error)
    }
}

impl<S> From<Rejected<S, ranges::Error>> for Decode {
    fn from(error: Rejected<S, ranges::Error>) -> Self {
        Self::Ranges(error.discard())
    }
}

impl From<hold::raw::OrderError> for Decode {
    fn from(error: hold::raw::OrderError) -> Self {
        match error {
            hold::raw::OrderError::Range { start, end } => Self::Range {
                start,
                end,
                maximum: u32::MAX as usize,
            },
            hold::raw::OrderError::Reserve(error) => Self::Reserve(error),
        }
    }
}

type Fixed = Bound<NonZero<usize>>;

pub(crate) enum Immediate<'a> {
    Body(&'a [u8]),
    Discard(NonZero<usize>),
}

pub(crate) trait Inline<'a> {
    fn admit(bound: Fixed, bytes: Option<&'a [u8]>) -> Self;
}

impl<'a> Inline<'a> for Immediate<'a> {
    fn admit(bound: Fixed, bytes: Option<&'a [u8]>) -> Self {
        match bytes {
            Some(bytes) => Self::Body(bytes),
            None => Self::Discard(bound.declared()),
        }
    }
}

impl Inline<'_> for Fixed {
    fn admit(bound: Fixed, _: Option<&[u8]>) -> Self {
        bound
    }
}

pub(crate) enum Payload<'ranges, 'pages, 'd, C: flow::Codec<'d>, I = Fixed> {
    Empty,
    Inline(I),
    Chunked(Borrowed<'ranges>),
    Streamed(
        flow::Flushed<'pages, <C::Buffer as flow::Buffer<'d>>::Ingress>,
        usize,
    ),
    Discarded(usize),
}

impl<'d, C: flow::Codec<'d>> Payload<'_, '_, 'd, C> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Inline(bound) => bound.declared().get(),
            Self::Discarded(len) => *len,
            Self::Chunked(body) => body.len(),
            Self::Streamed(_, len) => *len,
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
    assert!(size_of::<Payload<'static, 'static, 'static, Segmented>>() == 3 * size_of::<usize>());
    assert!(
        size_of::<Payload<'static, 'static, 'static, Segmented, Immediate<'static>>>()
            == 3 * size_of::<usize>()
    );
    assert!(mem::needs_drop::<
        Payload<'static, 'static, 'static, Segmented>,
    >());
};
