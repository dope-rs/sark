use std::{convert, ops::Deref};

use o3::{
    buffer::{self, pool, pool::owners, resident, segments, storage, storage::inline},
    mem,
};

use sark_core::duplex::input;

#[derive(Debug)]
pub struct Buf<'d>(segments::raw::Retained<'d>);

impl Buf<'_> {
    pub(crate) const fn new() -> Self {
        Self(segments::raw::Retained::new())
    }
}

type Data<'d> = segments::raw::Data<'d, convert::Infallible, convert::Infallible>;
type Permit = pool::Span<owners::Plain<pool::Width<1>>, pool::Owned, pool::Frozen>;

#[derive(Debug)]
pub struct DataPayload<'d> {
    pub(in crate::conn) bytes: segments::raw::Retained<'d>,
    pub(in crate::conn) permit: Permit,
}

impl<'d> DataPayload<'d> {
    pub fn discard(self) {
        drop(self);
    }

    pub(crate) fn into_parts(mut self) -> (Option<Data<'d>>, Permit) {
        (self.bytes.take(), self.permit)
    }

    pub fn copy_prefix<const CAP: usize, L: buffer::raw::Length>(
        &mut self,
        bytes: &mut inline::Bytes<CAP, L>,
    ) {
        self.bytes.copy_prefix(bytes);
    }

    /// # Safety
    /// The target's pool is distinct from the input's native connection pool.
    pub unsafe fn move_prefix(
        &mut self,
        target: &mut segments::raw::Retained<'d>,
        first: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
        limit: usize,
    ) -> Result<usize, segments::Error> {
        unsafe { self.bytes.try_move(target, first, limit) }
    }
}

impl<'d> Deref for DataPayload<'d> {
    type Target = segments::raw::Retained<'d>;

    fn deref(&self) -> &Self::Target {
        &self.bytes
    }
}

impl<'d> input::Buf<'d> for Buf<'d> {
    type Input = DataPayload<'d>;
    type Error = segments::Error;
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
        // SAFETY: the private generated row receives only DATA from its original H2 connection.
        match unsafe { self.0.try_join(&mut input.bytes) } {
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
