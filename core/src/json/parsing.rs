//! JSON decoding contracts.

use std::{num::NonZero, task::Poll};

use o3::buffer::storage;

use crate::json::{
    self, input,
    segment::{self, Materialize},
    writing,
};

/// Remaining containers below the current typed object; the root object is excluded.
#[derive(Clone, Copy, Debug)]
pub struct Depth(u8);

impl Depth {
    pub const ROOT: Self = Self(input::MAX_DEPTH as u8);

    pub fn child(self) -> json::Result<Self> {
        Ok(Self(self.nonzero()?.get() - 1))
    }

    pub(super) fn nonzero(self) -> json::Result<NonZero<u8>> {
        NonZero::new(self.0).ok_or(json::Error::Depth)
    }
}

#[derive(Debug)]
pub enum Error<'a> {
    Parse(json::Error),
    Missing(&'a str),
}

impl From<json::Error> for Error<'_> {
    fn from(error: json::Error) -> Self {
        Self::Parse(error)
    }
}

pub trait Decode: Sized {
    fn decode<'a>(input: storage::Shared) -> Result<Self, Error<'a>>;

    fn decode_ref<'a>(input: &'a [u8]) -> Result<Self, Error<'a>> {
        let input = storage::Shared::try_copy(input).map_err(json::Error::from)?;
        Self::decode(input)
    }
}

impl<T: segment::Decode> Decode for Vec<T> {
    fn decode<'a>(input: storage::Shared) -> Result<Self, Error<'a>> {
        let mut decoder = segment::Nested::<T>::try_json(input)?;
        loop {
            if let Poll::Ready(result) = decoder.step(NonZero::<usize>::MAX) {
                return result;
            }
        }
    }
}

/// Decodes a request-scoped view without copying the complete JSON body.
pub trait Request {
    type View<'req>: writing::TryEncode + writing::TrySize;

    fn decode<'req, 'input: 'req>(input: &'input [u8]) -> Result<Self::View<'req>, Error<'input>> {
        let (view, mut index) = Self::prefix(input, 0, Depth::ROOT)?;
        input::Input::finish(input, &mut index)?;
        Ok(view)
    }

    /// Decodes one object prefix using the budget below that object.
    /// Callers entering a nested object must first consume [`Depth::child`].
    #[doc(hidden)]
    fn prefix<'req, 'input: 'req>(
        input: &'input [u8],
        index: usize,
        depth: Depth,
    ) -> Result<(Self::View<'req>, usize), Error<'input>>;
}
