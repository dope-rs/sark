use o3::{buffer::segments::{Source, source::{Prepared, Sequence}}, mem};
use sark_core::duplex::{self, input, machine};

use crate::manifold::requests;

pub(in crate::manifold) struct Buf<'d> {
    input: Prepared<'d>,
}

impl<'d> Buf<'d> {
    pub(in crate::manifold::requests) const fn new(input: Prepared<'d>) -> Self {
        Self { input }
    }

    pub(in crate::manifold::requests) fn discard(self) -> usize {
        self.input.len()
    }
}

impl<'d> input::Buf<'d> for Buf<'d> {
    type Input = Sequence<'d>;
    type Error = requests::Error;
    type Receipt = usize;

    fn state(&self) -> input::Buffer {
        match self.input.is_empty() {
            true => input::Buffer::Empty,
            false => input::Buffer::Queued,
        }
    }

    fn push(
        &mut self,
        mut input: Self::Input,
    ) -> Result<(), mem::Rejected<Self::Input, Self::Error>> {
        match self.input.try_append(&mut input) {
            Ok(()) => Ok(()),
            Err(error) => Err(mem::Rejected::new(input, requests::Error::Segments(error))),
        }
    }

    fn take(&mut self) -> input::Take<'d, Self::Receipt> {
        let Some(part) = self.input.pop() else {
            return input::Take::Empty;
        };
        let input = Source::from(part);
        let bytes = input.len();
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
            <= core::mem::size_of::<Prepared<'static>>()
                + core::mem::size_of::<machine::Machine<'static, duplex::Never>>()
                + 16
    );
};
