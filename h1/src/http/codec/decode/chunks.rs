use std::{num, ops::ControlFlow};

use o3::{
    alloc,
    buffer::{storage::NonEmpty, write::Sink as _},
};

use crate::http::chunk::{self, scan::Mode, trailer};
use sark_core::{
    body::ingress::Boundary,
    http::payload::response::headers::list::{self, List},
};

pub(super) struct Output<'field> {
    pub(super) body: Vec<u8>,
    pub(super) trailers: List<'field>,
}

#[derive(Debug)]
pub enum Error {
    Framing(chunk::Error),
    Field(Conversion),
    Allocation(alloc::Error),
    Incomplete,
}

#[derive(Debug)]
pub struct Conversion {
    pub field: usize,
    pub cause: list::Error,
}

pub enum Event<'a> {
    NeedMore(Option<num::NonZero<usize>>),
    Chunk {
        consumed: num::NonZero<usize>,
        bytes: &'a [u8],
        boundary: Boundary,
    },
    Done {
        consumed: num::NonZero<usize>,
        fields: trailer::Fields<'a>,
    },
}

impl<'a> Mode<'a> for ControlFlow<trailer::Pending<'a>, Event<'a>> {
    fn data(
        consumed: num::NonZero<usize>,
        bytes: NonEmpty<&'a [u8]>,
        _: &'a [u8],
        boundary: Boundary,
    ) -> Option<Self> {
        Some(Self::Continue(Event::Chunk {
            consumed,
            bytes: bytes.into_storage(),
            boundary,
        }))
    }

    fn pending(_: &'a [u8], consumed: usize) -> Self {
        Self::Continue(Event::NeedMore(num::NonZero::new(consumed)))
    }

    fn trailer(pending: trailer::Pending<'a>) -> Option<Self> {
        Some(Self::Break(pending))
    }

    fn complete(_: &'a [u8], consumed: num::NonZero<usize>, bytes: &'a [u8]) -> Self {
        Self::Continue(Event::Done {
            consumed,
            fields: trailer::Fields::new(bytes),
        })
    }
}

pub struct Plan<'a> {
    event: Prepared<'a>,
}

enum Prepared<'a> {
    Event { next: Decoder, event: Event<'a> },
    Trailer(trailer::Pending<'a>),
}

impl<'a> Plan<'a> {
    pub fn commit(self, decoder: &mut Decoder) -> Event<'a> {
        match self.event {
            Prepared::Event { next, event } => {
                *decoder = next;
                event
            }
            Prepared::Trailer(_) => Event::NeedMore(None),
        }
    }

    /// Transfers partial trailer admission together with its exact input borrow.
    /// Retaining that prefix permits later input to be scanned only once.
    pub fn into_trailer(self) -> Result<trailer::Pending<'a>, Self> {
        match self.event {
            Prepared::Trailer(pending) => Ok(pending),
            event @ Prepared::Event { .. } => Err(Self { event }),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Decoder {
    framer: chunk::Framer,
    max_body: usize,
}

impl Default for Decoder {
    fn default() -> Self {
        Self::new()
    }
}

impl Decoder {
    pub const DEFAULT_MAX_BODY: usize = 100 * 1024 * 1024;

    pub fn new() -> Self {
        Self::with_limit(Self::DEFAULT_MAX_BODY)
    }

    pub fn with_limit(max_body: usize) -> Self {
        Self {
            framer: chunk::Framer::new(),
            max_body,
        }
    }

    /// Bounds an emitted body fragment without copying or limiting framing
    /// progress.
    pub fn decode_max<'a>(&self, buf: &'a [u8], max: usize) -> Result<Plan<'a>, Error> {
        let mut next = *self;
        let event = next
            .framer
            .advance(buf, next.max_body, &chunk::Framing::DEFAULT, max)
            .map_err(Error::Framing)?;
        let event = match event {
            ControlFlow::Continue(event) => Prepared::Event { next, event },
            ControlFlow::Break(pending) => Prepared::Trailer(pending),
        };
        Ok(Plan { event })
    }

    pub fn decode<'a>(&self, buf: &'a [u8]) -> Result<Plan<'a>, Error> {
        self.decode_max(buf, usize::MAX)
    }

    pub fn body(buf: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        Ok(Self::collect(buf)?.map(|result| result.body))
    }

    pub(super) fn collect<'field>(mut input: &[u8]) -> Result<Option<Output<'field>>, Error> {
        let mut framer = chunk::Framer::new();
        let mut body = Vec::new();
        loop {
            let event: chunk::Fragment = framer
                .advance(
                    input,
                    Self::DEFAULT_MAX_BODY,
                    &chunk::Framing::DEFAULT,
                    usize::MAX,
                )
                .map_err(Error::Framing)?;
            match event {
                chunk::Fragment::More(_) | chunk::Fragment::Trailer(_) => return Ok(None),
                chunk::Fragment::Data { rest, bytes, .. } => {
                    input = rest;
                    body.write_slice(&bytes).map_err(Error::Allocation)?;
                }
                chunk::Fragment::Complete { bytes, .. } => {
                    let mut trailers = List::new();
                    for (field, (name, value)) in trailer::Fields::new(bytes).enumerate() {
                        trailers
                            .try_push(name, value)
                            .map_err(|cause| Error::Field(Conversion { field, cause }))?;
                    }
                    return Ok(Some(Output { body, trailers }));
                }
            }
        }
    }
}

const _: () = {
    assert!(core::mem::size_of::<Error>() <= 5 * core::mem::size_of::<usize>());
    assert!(!core::mem::needs_drop::<Error>());
};
