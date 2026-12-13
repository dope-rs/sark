use o3::{buffer::segments, mem};
use sark_core::manifold::duplex::input;

use crate::conn::event::DataPayload;

#[derive(Debug)]
pub struct Buf<'d>(segments::raw::Retained<'d>);

impl Buf<'_> {
    pub(crate) const fn new() -> Self {
        Self(segments::raw::Retained::new())
    }
}

impl<'d> input::Buf<'d> for Buf<'d> {
    type Input = DataPayload<'d>;
    type Error = segments::raw::JoinError;
    type Receipt = ();

    fn state(&self) -> input::Buffer {
        if self.0.is_empty() {
            input::Buffer::Empty
        } else {
            input::Buffer::Queued
        }
    }

    fn push(
        &mut self,
        mut input: Self::Input,
    ) -> Result<(), mem::Rejected<Self::Input, Self::Error>> {
        match self.0.try_join(&mut input.bytes) {
            Ok(()) => Ok(()),
            Err(error) => Err(mem::Rejected::new(input, error)),
        }
    }

    fn take(&mut self) -> input::Take<'d, Self::Receipt> {
        match self.0.take() {
            None => input::Take::Empty,
            Some(input) => input::Take::Item {
                input: input.into_inline(),
                receipt: (),
            },
        }
    }
}
