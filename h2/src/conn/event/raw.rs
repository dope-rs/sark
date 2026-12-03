use std::{
    convert,
    mem::{ManuallyDrop, MaybeUninit},
    num::NonZero,
    ptr,
};

use o3::{
    buffer::{self, pool, pool::owners, resident, segments, storage, storage::inline},
    mem,
};

use crate::conn::event;

#[derive(Debug)]
pub struct DataPayload<'d> {
    pub(in crate::conn) bytes: event::Buf<'d>,
    pub(in crate::conn) permit:
        pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>,
}

impl<'d> DataPayload<'d> {
    pub fn discard(self) {
        drop(self);
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        Option<segments::raw::Data<'d, convert::Infallible, convert::Infallible>>,
        pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>,
    ) {
        let mut this = ManuallyDrop::new(self);
        let source = unsafe { this.bytes.data::<false>() };
        let permit = unsafe { ptr::read(&this.permit) };
        (source, permit)
    }

    /// # Safety
    /// This payload and target were issued by the same native connection segments::raw::Header.
    pub(crate) unsafe fn try_append(
        mut self,
        target: &mut event::Buf<'d>,
    ) -> Result<(), mem::Rejected<Self, segments::Error>> {
        match unsafe { target.append(&mut self.bytes) } {
            Ok(()) => Ok(()),
            Err(error) => Err(mem::Rejected::new(self, error)),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
    pub fn len(&self) -> usize {
        self.bytes.len()
    }
    pub fn count(&self) -> segments::Count {
        self.bytes.count()
    }
    pub fn contiguous(&self) -> Option<&[u8]> {
        self.bytes.contiguous()
    }

    pub fn chunks(&self) -> segments::raw::Cursor<'_, 'd, convert::Infallible> {
        let bytes = &self.bytes;
        if bytes.key.is_empty() {
            segments::raw::Cursor::empty()
        } else {
            // SAFETY: this live key and its retained root remain borrowed from the payload.
            unsafe {
                segments::raw::Cursor::from_key(bytes.root.assume_init_ref().get(), &bytes.key)
            }
        }
    }

    pub fn copy_prefix<const CAP: usize, L: buffer::raw::Length>(
        &mut self,
        bytes: &mut inline::Bytes<CAP, L>,
    ) {
        self.bytes.copy_prefix(bytes);
    }
    /// # Safety
    /// The destination key owns its exact live partition of a distinct root.
    /// EDGE=0 retains that root; EDGE=1 supplies its uninitialized final root field.
    pub unsafe fn move_prefix<const EDGE: usize>(
        &mut self,
        target: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
        key: &mut segments::raw::Key,
        root: [&mut MaybeUninit<
            mem::raw::Owner<
                segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
            >,
        >; EDGE],
        limit: usize,
    ) -> Result<usize, segments::Error> {
        let input = &mut self.bytes;
        let whole = input.len();
        let Some(amount) = NonZero::new(limit.min(whole)) else {
            return Ok(0);
        };
        unsafe {
            key.try_move::<EDGE>(
                target,
                input.root.assume_init_ref().get(),
                &mut input.key,
                amount,
                whole,
                root,
            )?;
            if amount.get() == whole {
                input.root.assume_init_drop();
            }
        }
        Ok(amount.get())
    }
}
