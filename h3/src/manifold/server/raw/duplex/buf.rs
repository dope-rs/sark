use crate::manifold::requests::Error;
use o3::{
    buffer::{resident, segments, storage},
    mem::{self, Rejected},
};
use sark_core::duplex::input::{self, Buffer, Take};
use std::convert::Infallible;

pub(in crate::manifold) struct Buf<'d> {
    root: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
    key: segments::raw::Key,
}

impl<'d> Buf<'d> {
    pub(in crate::manifold) const fn new(
        root: mem::raw::Owner<
            segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
        >,
    ) -> Self {
        Self {
            root,
            key: segments::raw::Key::EMPTY,
        }
    }

    pub(in crate::manifold) fn discard(self) -> usize {
        unsafe { self.root.get().len(&self.key) }
    }
}

impl Drop for Buf<'_> {
    fn drop(&mut self) {
        unsafe { self.key.clear(self.root.get()) };
    }
}

impl<'d> input::Buf<'d> for Buf<'d> {
    type Input = Option<segments::raw::Data<'d, (), Infallible>>;
    type Error = Error;
    type Receipt = usize;

    fn state(&self) -> Buffer {
        match self.key.is_empty() {
            true => Buffer::Empty,
            false => Buffer::Queued,
        }
    }

    fn push(&mut self, input: Self::Input) -> Result<(), Rejected<Self::Input, Self::Error>> {
        let Some(input) = input else { return Ok(()) };
        match unsafe { self.key.try_append::<1, _>(self.root.get(), input) } {
            Ok(()) => Ok(()),
            Err(rejected) => {
                let (input, error) = rejected.into_parts();
                Err(Rejected::new(Some(input), Error::Segments(error)))
            }
        }
    }

    fn take(&mut self) -> Take<'d, Self::Receipt> {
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
