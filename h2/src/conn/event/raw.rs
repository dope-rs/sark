use std::{mem::MaybeUninit, num::NonZero};

use o3::{
    buffer::{
        self, resident, segments,
        storage::{self, inline},
    },
    mem::{Rejected, raw::Owner},
};


use super::{Buf, DataPayload};

impl<'d> Buf<'d> {
    pub(crate) const fn new() -> Self {
        Self {
            root: MaybeUninit::uninit(),
            key: segments::raw::Key::EMPTY,
        }
    }

    /// # Safety
    /// The two disjoint keys belong to this same native connection's segments::raw::Header.
    unsafe fn append(&mut self, source: &mut Self) -> Result<(), segments::Error> {
        if source.key.is_empty() {
            return Ok(());
        }
        if self.key.is_empty() {
            self.root.write(unsafe { source.root.assume_init_read() });
            self.key = std::mem::replace(&mut source.key, segments::raw::Key::EMPTY);
            return Ok(());
        }
        unsafe {
            self.key.try_join(self.root.assume_init_ref().get(), &mut source.key)?;
            source.root.assume_init_drop();
        }
        Ok(())
    }

    /// # Safety
    /// TAKE=false consumes all byte ownership and requires suppressing this Buf's Drop.
    unsafe fn data<const TAKE: bool>(
        &mut self,
    ) -> Option<segments::raw::Data<'d, core::convert::Infallible, core::convert::Infallible>> {
        if self.key.is_empty() {
            return None;
        }
        let root = unsafe { self.root.assume_init_read() };
        let key = if TAKE {
            std::mem::replace(&mut self.key, segments::raw::Key::EMPTY)
        } else {
            unsafe { std::ptr::read(&self.key) }
        };
        Some(unsafe { key.into_data(root) })
    }

    pub(crate) fn take(
        &mut self,
    ) -> Option<segments::raw::Data<'d, core::convert::Infallible, core::convert::Infallible>> {
        unsafe { self.data::<true>() }
    }

    pub fn is_empty(&self) -> bool {
        self.key.is_empty()
    }

    pub fn len(&self) -> usize {
        if self.key.is_empty() {
            0
        } else {
            unsafe { self.root.assume_init_ref().get().len(&self.key) }
        }
    }

    pub fn count(&self) -> segments::Count {
        if self.key.is_empty() {
            segments::Count::EMPTY
        } else {
            unsafe { self.root.assume_init_ref().get().count(&self.key) }
        }
    }

    pub fn contiguous(&self) -> Option<&[u8]> {
        if self.key.is_empty() {
            Some(&[])
        } else {
            unsafe { self.root.assume_init_ref().get().contiguous(&self.key) }
        }
    }

    pub fn copy_prefix<const CAP: usize, L: buffer::raw::Length>(
        &mut self,
        bytes: &mut inline::Bytes<CAP, L>,
    ) {
        let whole = self.len();
        let mut output = bytes.fit(whole);
        let amount = output.as_mut().len();
        if amount == 0 {
            return;
        }
        unsafe {
            self.key.copy_prefix(self.root.assume_init_ref().get(), output.as_mut(), whole);
            if amount == whole {
                self.root.assume_init_drop();
            }
        }
        output.commit();
    }
}

impl Drop for Buf<'_> {
    fn drop(&mut self) {
        if !self.key.is_empty() {
            unsafe {
                self.key.clear(self.root.assume_init_ref().get());
                self.root.assume_init_drop();
            }
        }
    }
}

impl<'d> DataPayload<'d> {
    pub fn discard(self) {
        drop(self);
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        Option<segments::raw::Data<'d, core::convert::Infallible, core::convert::Infallible>>,
        super::Permit,
    ) {
        let mut this = std::mem::ManuallyDrop::new(self);
        let source = unsafe { this.bytes.data::<false>() };
        let permit = unsafe { std::ptr::read(&this.permit) };
        (source, permit)
    }

    /// # Safety
    /// This payload and target were issued by the same native connection segments::raw::Header.
    pub(crate) unsafe fn try_append(
        mut self,
        target: &mut Buf<'d>,
    ) -> Result<(), Rejected<Self, segments::Error>> {
        match unsafe { target.append(&mut self.bytes) } {
            Ok(()) => Ok(()),
            Err(error) => Err(Rejected::new(self, error)),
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

    pub fn chunks(&self) -> segments::raw::Cursor<'_, 'd, core::convert::Infallible> {
        let bytes = &self.bytes;
        if bytes.key.is_empty() {
            segments::raw::Cursor::empty()
        } else {
            // SAFETY: this live key and its retained root remain borrowed from the payload.
            unsafe { segments::raw::Cursor::from_key(bytes.root.assume_init_ref().get(), &bytes.key) }
        }
    }

    pub fn copy_prefix<const CAP: usize, L: buffer::raw::Length>(
        &mut self,
        bytes: &mut inline::Bytes<CAP, L>,
    ) {
        self.bytes.copy_prefix(bytes);
    }
}

/// # Safety
/// The destination key owns its exact live partition of a distinct root.
/// EDGE=0 retains that root; EDGE=1 supplies its uninitialized final root field.
pub unsafe fn move_prefix<'d, const EDGE: usize>(
    input: &mut DataPayload<'d>,
    target: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    key: &mut segments::raw::Key,
    root: [&mut MaybeUninit<Owner<segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>>>; EDGE],
    limit: usize,
) -> Result<usize, segments::Error> {
    let input = &mut input.bytes;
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
