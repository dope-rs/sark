use std::ops;

use o3::buffer::{segments::queue, write::consume::Consume as _};
use sark_core::life::session;

use crate::{conn, frame};

pub(crate) enum Input<'a, 'bytes, C> {
    Queued(&'a mut queue::Fifo<C>, ops::Range<usize>, usize),
    /// One unpadded HEADERS payload, split from the original receive turn.
    Borrowed(&'bytes [u8], &'a mut usize),
}

pub(crate) enum Bytes<'a, C> {
    Queued(queue::Slice<'a, C>),
    Borrowed(&'a [u8]),
}

impl<C: session::Storage> Input<'_, '_, C> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Queued(_, range, _) => range.len(),
            Self::Borrowed(payload, _) => payload.len(),
        }
    }

    pub(crate) fn get(&self) -> Result<Bytes<'_, C>, conn::Error> {
        match self {
            Self::Queued(queue, range, _) => queue
                .prefix(usize::MAX)
                .get(range.clone())
                .map(Bytes::Queued)
                .ok_or(conn::Error::InputRange {
                    offset: range.start,
                    need: range.len(),
                    have: queue.len(),
                }),
            Self::Borrowed(payload, _) => Ok(Bytes::Borrowed(payload)),
        }
    }

    pub(crate) fn consume(self) -> Result<(), conn::Error> {
        match self {
            Self::Queued(queue, _, total) => queue.try_consume(total).map_err(conn::Error::Consume),
            Self::Borrowed(payload, consumed) => {
                *consumed += frame::HEADER_LEN + payload.len();
                Ok(())
            }
        }
    }
}

impl<'a, C: session::Storage> Bytes<'a, C> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Queued(bytes) => bytes.len(),
            Self::Borrowed(bytes) => bytes.len(),
        }
    }

    pub(crate) fn split(&self) -> (&'a [u8], Option<queue::Iter<'a, C>>) {
        match self {
            Self::Queued(bytes) => {
                let mut rest = bytes.fragments();
                let first = rest.next().unwrap_or_default();
                (first, (first.len() != bytes.len()).then_some(rest))
            }
            Self::Borrowed(bytes) => (*bytes, None),
        }
    }

    pub(crate) fn fragments(&self) -> impl Iterator<Item = &'a [u8]> {
        let (one, many) = match self {
            Self::Queued(bytes) => (None, Some(bytes.fragments())),
            Self::Borrowed(bytes) => (Some(*bytes), None),
        };
        one.into_iter().chain(many.into_iter().flatten())
    }
}
