use std::{convert::Infallible, num::NonZero, ops};

use o3::buffer::{
    resident,
    segments,
    storage,
    write::consume,
};

use crate::{Source as _, conn};

pub(in crate::conn) struct Buf<'d> {
    root: o3::mem::raw::Owner<segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>>,
    key: segments::raw::Key,
}

impl<'d> Buf<'d> {
    pub(in crate::conn) fn try_new(
        pool: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) -> Result<Self, conn::Error> {
        Ok(Self {
            root: pool.try_hold().map_err(conn::Error::Retain)?,
            key: segments::raw::Key::EMPTY,
        })
    }

    pub(in crate::conn) fn is_empty(&self) -> bool {
        self.key.is_empty()
    }

    pub(in crate::conn) fn front(&self) -> Option<&[u8]> {
        self.chunks().next()
    }

    pub(in crate::conn) fn copy(&self, output: &mut [u8]) -> Result<(), conn::Error> {
        let present = self.len();
        let written = self.cursor().copy_into(output);
        if written == output.len() && present != 0 {
            return Ok(());
        }
        Err(conn::Error::ReceiveCopy {
            requested: output.len(),
            written,
            available: present,
        })
    }

    pub(in crate::conn) fn append(&mut self, source: &[u8]) -> Result<(), conn::Error> {
        if source.is_empty() {
            return Ok(());
        }
        let source = match storage::Shared::try_copy(source) {
            Ok(source) => source,
            Err(error) => return Err(conn::Error::Build(error.into())),
        };
        self.push(storage::Shared::<resident::State<'_>>::from(source))
    }

    pub(in crate::conn) fn append_owned(&mut self, mut source: Vec<u8>) -> Result<(), conn::Error> {
        if source.is_empty() {
            return Ok(());
        }
        let owner = match storage::Shared::try_from(&mut source) {
            Ok(owner) => owner,
            Err(error) => {
                return Err(conn::Error::Build(storage::BuildError::Exhausted(error)));
            }
        };
        self.push(storage::Shared::<resident::State<'_>>::from(owner))
    }

    pub(in crate::conn) fn push(
        &mut self,
        source: storage::Shared<resident::State<'d>>,
    ) -> Result<(), conn::Error> {
        let source = match storage::NonEmpty::try_new(source) {
            Ok(source) => source,
            Err(empty) => {
                drop(empty);
                return Ok(());
            }
        };
        // SAFETY: this buffer solely owns its key; no cursor or byte loan remains.
        match unsafe { self.key.try_insert(self.root.get(), source) } {
            Ok(()) => Ok(()),
            Err(rejected) => {
                let (source, error) = rejected.into_parts();
                drop(source);
                Err(conn::Error::SegmentPush(error))
            }
        }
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
        range: ops::Range<usize>,
    ) -> Result<Option<segments::raw::Data<'d, (), Infallible>>, conn::Error> {
        let stored = self.len();
        if range.start > range.end || range.end > stored {
            return Err(conn::Error::ReceiveRange {
                start: range.start,
                end: range.end,
                len: range.end,
                available: stored,
            });
        }
        // SAFETY: this buffer owns the original partition and no decoding loan remains.
        let payload = unsafe { self.key.try_take(self.root.get(), range.end) }
            .map_err(conn::Error::SegmentTake)?;
        match payload {
            Some(mut payload) => {
                if let Some(start) = NonZero::new(range.start) {
                    if range.start == range.end {
                        drop(payload);
                        return Ok(None);
                    }
                    // SAFETY: range admission and exact take establish this proper prefix.
                    unsafe { payload.cut::<0>(start).discard() };
                }
                Ok(Some(payload))
            }
            None => Ok(None),
        }
    }

    pub(in crate::conn) fn clear(&mut self) {
        // SAFETY: this buffer solely owns its key and all input loans have ended.
        unsafe { self.key.clear(self.root.get()) };
        self.key = segments::raw::Key::EMPTY;
    }
}

impl Drop for Buf<'_> {
    fn drop(&mut self) {
        // SAFETY: the key's nodes return before this buffer's retained root edge.
        unsafe { self.key.clear(self.root.get()) };
    }
}

pub(crate) type Chunks<'a, 'd> = segments::raw::Cursor<'a, 'd, Infallible>;

impl<'d> crate::Source for Buf<'d> {
    type Chunks<'a>
        = Chunks<'a, 'd>
    where
        Self: 'a;

    fn len(&self) -> usize {
        // SAFETY: this immutable loan retains the exact sole partition.
        unsafe { self.root.get().len(&self.key) }
    }

    fn chunks(&self) -> Self::Chunks<'_> {
        // SAFETY: the shared key loan prevents node and byte mutation.
        unsafe { segments::raw::Cursor::from_key(self.root.get(), &self.key) }
    }
}
