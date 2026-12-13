use core::{convert::Infallible, ops::Range};

use o3::{
    buffer::{
        resident, segments,
        storage::{NonEmpty, Shared},
        write::consume,
    },
    mem::{self, Rejected, rc},
};
use sark_core::manifold::duplex::input::{self, Buffer, Take};

use crate::{Source, conn};

type Pool<'d> = segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>;

pub(crate) struct Buf<'d, const DUPLEX: bool = false>(
    segments::raw::Lane<'d, mem::raw::Owner<Pool<'d>>, DUPLEX>,
);

impl<const DUPLEX: bool> Buf<'_, DUPLEX> {
    pub(in crate::conn) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(in crate::conn) fn clear(&mut self) {
        self.0.clear();
    }
}

impl<'d> Buf<'d> {
    pub(in crate::conn) fn try_new(pool: &Pool<'d>) -> Result<Self, conn::Error> {
        Ok(Self(segments::raw::Lane::from_owner(
            pool.try_hold().map_err(conn::Error::Retain)?,
        )))
    }

    pub(in crate::conn) fn front(&self) -> Option<&[u8]> {
        self.chunks().next()
    }

    pub(in crate::conn) fn push(
        &mut self,
        source: Shared<resident::State<'d>>,
    ) -> Result<(), conn::Error> {
        let Ok(source) = NonEmpty::try_new(source) else {
            return Ok(());
        };
        self.0
            .try_push(source)
            .map_err(|cause| conn::Error::SegmentPush(cause.discard()))
    }

    pub(in crate::conn) fn try_advance(&mut self, n: usize) -> Result<(), consume::Error> {
        self.0.try_consume(n)
    }

    pub(in crate::conn) fn take_payload(
        &mut self,
        range: Range<usize>,
    ) -> Result<Option<segments::raw::Data<'d, (), Infallible>>, conn::Error> {
        let (start, end) = (range.start, range.end);
        self.0.try_take(range).map_err(|cause| match cause {
            segments::Error::Boundary(cause) => conn::Error::ReceiveRange {
                start,
                end,
                len: end,
                available: cause.into_parts().1,
            },
            cause => conn::Error::SegmentTake(cause),
        })
    }
}

impl<'d> Buf<'d, true> {
    pub(crate) fn duplex(pool: &segments::raw::Inbox<'d>) -> Result<Self, rc::Error> {
        pool.try_open().map(Self)
    }
}

impl<'d, const DUPLEX: bool> Source for Buf<'d, DUPLEX> {
    type Chunks<'a>
        = segments::raw::Cursor<'a, 'd, Infallible>
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.0.len()
    }

    fn chunks(&self) -> Self::Chunks<'_> {
        self.0.chunks()
    }
}

impl<'d> input::Buf<'d> for Buf<'d, true> {
    type Input = Option<segments::raw::Data<'d, (), Infallible>>;
    type Error = segments::Error;
    type Receipt = usize;

    fn state(&self) -> Buffer {
        match self.is_empty() {
            true => Buffer::Empty,
            false => Buffer::Queued,
        }
    }

    fn push(&mut self, input: Self::Input) -> Result<(), Rejected<Self::Input, Self::Error>> {
        let Some(input) = input else { return Ok(()) };
        if let Err(cause) = self.0.try_append(input) {
            let (input, error) = cause.into_parts();
            return Err(Rejected::new(Some(input), error));
        }
        Ok(())
    }

    fn take(&mut self) -> Take<'d, Self::Receipt> {
        let Some(part) = self.0.pop() else {
            return Take::Empty;
        };
        let input = segments::raw::Data::from(part);
        let bytes = input.len().get();
        Take::Item {
            input,
            receipt: bytes,
        }
    }
}
