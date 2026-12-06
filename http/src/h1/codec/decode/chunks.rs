use std::num;

use o3::alloc;

use crate::{
    h1::{
        chunk::{self, trailer},
        codec::decode::sealed,
    },
    payload::response::headers::list::{self, List},
};

pub(crate) struct Output<'field> {
    pub(crate) body: Vec<u8>,
    pub(crate) trailers: List<'field>,
}

const MAX_BODY_SIZE: usize = 100 * 1024 * 1024;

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
        boundary: chunk::Boundary,
    },
    Done {
        consumed: num::NonZero<usize>,
        fields: trailer::Fields<'a>,
    },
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
    pub const DEFAULT_MAX_BODY: usize = MAX_BODY_SIZE;

    pub fn new() -> Self {
        Self::with_limit(MAX_BODY_SIZE)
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
            chunk::Fragment::Data {
                consumed,
                bytes,
                boundary,
            } => Event::Chunk {
                consumed,
                bytes,
                boundary,
            },
            chunk::Fragment::Trailer(partial) => {
                return Ok(Plan {
                    event: Prepared::Trailer(partial),
                });
            }
            chunk::Fragment::Complete {
                consumed,
                bytes: lines,
            } => Event::Done {
                consumed,
                fields: trailer::Fields::new(lines),
            },
            chunk::Fragment::More(consumed) => Event::NeedMore(num::NonZero::new(consumed)),
        };
        Ok(Plan {
            event: Prepared::Event { next, event },
        })
    }

    pub fn decode<'a>(&self, buf: &'a [u8]) -> Result<Plan<'a>, Error> {
        self.decode_max(buf, usize::MAX)
    }

    pub fn body(buf: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        Ok(sealed::chunks(buf, MAX_BODY_SIZE)?.map(|result| result.body))
    }
}

const _: () = {
    assert!(core::mem::size_of::<Error>() <= 5 * core::mem::size_of::<usize>());
    assert!(!core::mem::needs_drop::<Error>());
};
