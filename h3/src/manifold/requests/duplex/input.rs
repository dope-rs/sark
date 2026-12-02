use o3::buffer::storage::Shared;
use std::convert::Infallible;

use o3::{
    buffer::{
        resident,
        segments,
        storage::NonEmpty,
    },
    mem,
};
use sark_core::duplex::{self, input, machine};

use crate::manifold::requests;

pub(in crate::manifold) struct Buf<'d> {
    root: mem::raw::Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>,
    key: segments::raw::Key,
}

impl<'d> Buf<'d> {
    pub(in crate::manifold::requests) const fn new(
        root: mem::raw::Owner<segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>>,
    ) -> Self {
        Self {
            root,
            key: segments::raw::Key::EMPTY,
        }
    }

    pub(in crate::manifold::requests) fn discard(self) -> usize {
        // SAFETY: this buffer solely owns the key in its retained native root.
        unsafe { self.root.get().len(&self.key) }
    }
}

impl Drop for Buf<'_> {
    fn drop(&mut self) {
        // SAFETY: no input loan remains and this buffer solely owns its partition.
        unsafe { self.key.clear(self.root.get()) };
    }
}

impl<'d> input::Buf<'d> for Buf<'d> {
    type Input = Option<segments::raw::Data<'d, (), Infallible>>;
    type Error = requests::Error;
    type Receipt = usize;

    fn state(&self) -> input::Buffer {
        match self.key.is_empty() {
            true => input::Buffer::Empty,
            false => input::Buffer::Queued,
        }
    }

    fn push(&mut self, input: Self::Input) -> Result<(), mem::Rejected<Self::Input, Self::Error>> {
        let Some(input) = input else { return Ok(()) };
        // SAFETY: ingress issued this disjoint input; this Book root is its distinct destination.
        match unsafe { self.key.try_append::<1, _>(self.root.get(), input) } {
            Ok(()) => Ok(()),
            Err(rejected) => {
                let (input, error) = rejected.into_parts();
                Err(mem::Rejected::new(
                    Some(input),
                    requests::Error::Segments(error),
                ))
            }
        }
    }

    fn take(&mut self) -> input::Take<'d, Self::Receipt> {
        // SAFETY: the previous input loan ended before this sole-key pop.
        let Some(part) = (unsafe { self.key.pop(self.root.get()) }) else {
            return input::Take::Empty;
        };
        let input = segments::raw::Data::from(part);
        let bytes = input.len().get();
        input::Take::Item {
            input,
            receipt: bytes,
        }
    }
}

pub(in crate::manifold) type Input<'d, D> = input::State<'d, D, Buf<'d>>;

const _: () = {
    assert!(
        core::mem::size_of::<Input<'static, duplex::Never>>()
            <= core::mem::size_of::<Buf<'static>>()
                + core::mem::size_of::<machine::Machine<'static, duplex::Never>>()
                + 16
    );
};
