use core::{convert::Infallible, num::NonZero, ops::Range};

use o3::{
    buffer::{
        resident, segments,
        storage::{NonEmpty, Shared},
        write::consume,
    },
    mem::{self, Rejected},
};
use sark_core::duplex::input::{self, Buffer, Take};

use crate::{Source, conn};

pub(crate) struct Buf<'d, const DUPLEX: bool = false> {
    root: mem::raw::Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>,
    key: segments::raw::Key,
}

impl<'d, const DUPLEX: bool> Buf<'d, DUPLEX> {
    fn new(
        root: mem::raw::Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>,
    ) -> Self {
        Self {
            root,
            key: segments::raw::Key::EMPTY,
        }
    }

    pub(in crate::conn) fn is_empty(&self) -> bool {
        self.key.is_empty()
    }

    pub(in crate::conn) fn clear(&mut self) {
        // SAFETY: this buffer holds the sole key to its partition and no loans remain.
        unsafe { self.key.clear(self.root.get()) };
        self.key = segments::raw::Key::EMPTY;
    }
}

impl<'d> Buf<'d> {
    pub(in crate::conn) fn try_new(
        pool: &segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>,
    ) -> Result<Self, conn::Error> {
        Ok(Self::new(pool.try_hold().map_err(conn::Error::Retain)?))
    }

    pub(in crate::conn) fn front(&self) -> Option<&[u8]> {
        self.chunks().next()
    }

    pub(in crate::conn) fn copy(&self, output: &mut [u8]) -> Result<(), conn::Error> {
        let mut cursor = self.cursor();
        let present = cursor.remaining();
        let written = cursor.copy_into(output);
        if written == output.len() && present != 0 {
            return Ok(());
        }
        Err(conn::Error::ReceiveCopy {
            requested: output.len(),
            written,
            available: present,
        })
    }

    pub(in crate::conn) fn push(
        &mut self,
        source: Shared<resident::State<'d>>,
    ) -> Result<(), conn::Error> {
        let Ok(source) = NonEmpty::try_new(source) else {
            return Ok(());
        };
        // SAFETY: this buffer solely owns its key; no cursor or byte loan remains.
        unsafe { self.key.try_insert(self.root.get(), source) }
            .map_err(|cause| conn::Error::SegmentPush(cause.discard()))
    }

    pub(in crate::conn) fn try_advance(&mut self, n: usize) -> Result<(), consume::Error> {
        let whole = self.len();
        consume::Error::check(n, whole)?;
        if let Some(amount) = NonZero::new(n) {
            // SAFETY: the checked prefix belongs to this unchanged sole key.
            unsafe { self.key.consume(self.root.get(), amount, whole) };
        }
        Ok(())
    }

    pub(in crate::conn) fn take_payload(
        &mut self,
        range: Range<usize>,
    ) -> Result<Option<segments::raw::Data<'d, (), Infallible>>, conn::Error> {
        let stored = 'invalid: {
            if range.start > range.end {
                break 'invalid self.len();
            }
            // SAFETY: this buffer owns the partition and no decoding loan remains.
            let mut payload = match unsafe { self.key.try_take(self.root.get(), range.end) } {
                Ok(Some(data)) => data,
                Ok(None) => return Ok(None),
                Err(segments::Error::Boundary(cause)) => break 'invalid cause.into_parts().1,
                Err(cause) => return Err(conn::Error::SegmentTake(cause)),
            };
            if let Some(start) = NonZero::new(range.start) {
                if range.start == range.end {
                    return Ok(None);
                }
                // SAFETY: try_take admitted end and start is a positive proper prefix.
                unsafe { payload.cut::<0>(start).discard() };
            }
            return Ok(Some(payload));
        };
        Err(conn::Error::ReceiveRange {
            start: range.start,
            end: range.end,
            len: range.end,
            available: stored,
        })
    }
}

impl<'d> Buf<'d, true> {
    /// # Safety
    /// This duplex pool must be disjoint from all pooled DATA supplied to the session.
    pub(crate) unsafe fn duplex(
        root: mem::raw::Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>,
    ) -> Self {
        Self::new(root)
    }
}

impl<const DUPLEX: bool> Drop for Buf<'_, DUPLEX> {
    fn drop(&mut self) {
        // SAFETY: the last owner retires the partition before releasing its retained root.
        unsafe { self.key.clear(self.root.get()) };
    }
}

impl<'d, const DUPLEX: bool> Source for Buf<'d, DUPLEX> {
    type Chunks<'a>
        = segments::raw::Cursor<'a, 'd, Infallible>
    where
        Self: 'a;

    fn len(&self) -> usize {
        // SAFETY: this immutable loan holds the exact sole partition.
        unsafe { self.root.get().len(&self.key) }
    }

    fn chunks(&self) -> Self::Chunks<'_> {
        // SAFETY: the shared key loan prevents node and byte mutation.
        unsafe { segments::raw::Cursor::from_key(self.root.get(), &self.key) }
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
        // SAFETY: duplex construction establishes disjoint input/target pools.
        if let Err(cause) = unsafe { self.key.try_append::<1, _>(self.root.get(), input) } {
            let (input, error) = cause.into_parts();
            return Err(Rejected::new(Some(input), error));
        }
        Ok(())
    }

    fn take(&mut self) -> Take<'d, Self::Receipt> {
        // SAFETY: the exclusive buffer loan includes the live root and sole key.
        let Some(part) = (unsafe { self.key.pop(self.root.get()) }) else {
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
