use core::{convert::Infallible, mem};

use crate::field::metadata::map::record;

pub mod plain;
pub(in crate::field::metadata) mod scratch;
pub(in crate::field::metadata) mod tagged;

use o3::buffer::{
    pool,
    write::{self, consume},
};
use write::edit;

use crate::field::{
    Indexing, head,
    metadata::{
        block,
        hpack::huffman::decoder,
        section::{rules, state::Decoder, storage},
        strings::Cursor,
    },
};

/// Failure while lowering a decoded compressed field into request-owned storage.
#[derive(Clone, PartialEq, Eq)]
#[doc(hidden)]
#[derive(Debug)]
pub enum Error {
    Plain(plain::Error),
    Layout([usize; 3]),
    Prefix(storage::Tag, usize),
    Capacity {
        cause: consume::Error,
    },
    Scratch(storage::Error),
    Edit(edit::Error),
    Write(consume::Error),
    SinkProgress {
        cause: consume::Error,
        stored: [usize; 2],
        remaining: usize,
        input: [usize; 3],
    },
}

impl From<Infallible> for Error {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

impl From<plain::Error> for Error {
    fn from(error: plain::Error) -> Self {
        Self::Plain(error)
    }
}

#[doc(hidden)]
pub enum StringError {
    Bound(decoder::Error),
    Decode {
        cause: decoder::DecodeError<Infallible>,
        progress: decoder::Progress,
    },
    Store(Error),
}

pub trait Payload: Sized {
    fn feed(
        &mut self,
        lease: &mut pool::Span,
        cursor: &mut Cursor,
        input: &[u8],
    ) -> Result<(), StringError>;
    fn cancel(self, lease: &mut pool::Span, scratch: &mut storage::Scratch);
}

pub trait Commit<S>: Payload {
    fn commit<A: rules::Push>(
        self,
        state: &mut S,
        lease: &mut pool::Span,
        scratch: &mut storage::Scratch,
    );
}

impl Payload for Infallible {
    fn feed(&mut self, _: &mut pool::Span, _: &mut Cursor, _: &[u8]) -> Result<(), StringError> {
        match *self {}
    }

    fn cancel(self, _: &mut pool::Span, _: &mut storage::Scratch) {
        match self {}
    }
}

impl<S> Commit<S> for Infallible {
    fn commit<A: rules::Push>(self, _: &mut S, _: &mut pool::Span, _: &mut storage::Scratch) {
        match self {}
    }
}

const _: () = assert!(mem::size_of::<Result<(), Error>>() == mem::size_of::<Error>());
const _: () = assert!(mem::size_of::<Result<(), StringError>>() == mem::size_of::<Error>());

pub(super) fn push<P: rules::Plan, A: rules::Push>(
    state: &mut Decoder<P, impl block::Initial>,
    lease: &mut pool::Span,
    scratch: &mut storage::Scratch,
    decision: rules::Decision<P::Inspect>,
    name: record::Span<'_>,
    value: record::Span<'_>,
    indexing: Indexing,
) -> Result<(), Error> {
    let field = record::View::new(name, value).with_index(indexing);
    match decision {
        rules::Decision::Discard(known) => {
            state.retain::<A>(known, field, lease.as_slice(), scratch.authority());
        }
        rules::Decision::Inspect(token, known) => {
            state.inspect::<A>(token, known, field, lease, scratch.authority());
        }
        rules::Decision::Skip => {}
        rules::Decision::Scratch => {
            let (first, second) = value.parts();
            scratch
                .try_replace([first, second])
                .map_err(Error::Scratch)?;
            scratch.indexing = indexing;
            let keep = state.retain::<A>(
                head::Name::Authority,
                record::View::new(name, record::Span::from_slice(scratch.authority()))
                    .with_index(indexing),
                lease.as_slice(),
                scratch.authority(),
            );
            match keep {
                rules::Retention::Retain => state.store(
                    head::Name::Authority,
                    rules::Store::Scratch,
                    0..scratch.authority().len(),
                    lease,
                ),
                rules::Retention::Discard => scratch.clear(),
            }
        }
        rules::Decision::Tagged(known, tag) => {
            let len = value.len();
            let prefix = tag
                .prefix_with(len, indexing)
                .ok_or(Error::Prefix(tag, len))?;
            let start = lease.len();
            let end = start
                .checked_add(storage::Tag::PREFIX_LEN)
                .and_then(|offset| offset.checked_add(len))
                .ok_or(Error::Layout([start, name.len(), len]))?;
            let value_at = start + storage::Tag::PREFIX_LEN;
            let (first, second) = value.parts();
            let append =
                pool::Append::try_prefixed(lease, prefix, [first, second]).map_err(Error::Write)?;
            let keep = if known == head::Name::Path && tag == storage::Tag::PATH {
                state.path(value, value_at)
            } else {
                state.retain::<A>(known, field, append.as_slice(), scratch.authority())
            };
            if keep == rules::Retention::Retain {
                append.commit();
                state.store(known, rules::Store::Tagged(tag), value_at..end, lease);
            }
        }
    }
    Ok(())
}

struct Writer<'a, W> {
    bytes: W,
    scan: &'a mut block::Value,
}

impl<W: write::Sink> write::Sink for Writer<'_, W> {
    type Error = W::Error;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        self.bytes.write_slice(bytes)?;
        self.scan.extend(bytes);
        Ok(())
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        self.bytes.write_slices(slices)?;
        for bytes in slices {
            self.scan.extend(bytes);
        }
        Ok(())
    }
}
