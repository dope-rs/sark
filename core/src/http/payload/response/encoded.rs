use std::{convert::Infallible, num::NonZero};

use crate::http::payload::response::{Encode, bounded, exact};
use o3::{
    buffer::{
        storage,
        write::{self, SpareExt, consume},
    },
    mem::Rejected,
};

pub trait Prepared: Sized {
    const EXACT_MAX: Option<NonZero<usize>> = None;

    fn limit(&self) -> usize;
    fn into_parts(self) -> (usize, impl Encode);

    fn borrowed(&self) -> Option<impl Encode + '_> {
        None::<Infallible>
    }

    fn write_to<W>(self, out: &mut W) -> Result<(), consume::Error>
    where
        W: write::Init<Error = consume::Error>,
    {
        if let Some(encoder) = self.borrowed() {
            return encoder.encode(out);
        }
        self.into_parts().1.encode(out)
    }

    fn build(self) -> Result<storage::Owned, storage::BuildError<consume::Error>> {
        let limit = self.limit();
        self.build_bound(limit)
    }

    fn build_bound(
        self,
        limit: usize,
    ) -> Result<storage::Owned, storage::BuildError<consume::Error>> {
        let mut owner = storage::Owned::try_with(limit)?;
        let mut spare = owner.spare();
        self.write_to(&mut spare)
            .map_err(storage::BuildError::Build)?;
        write::Commit::commit(spare);
        Ok(owner)
    }
}

impl<B: Encode> Prepared for (usize, B) {
    fn limit(&self) -> usize {
        self.0
    }

    fn into_parts(self) -> (usize, impl Encode) {
        self
    }
}

impl<const SHORT: bool> Prepared for write::Digits<SHORT> {
    const EXACT_MAX: Option<NonZero<usize>> = NonZero::new(Self::MAX_LEN);

    fn limit(&self) -> usize {
        self.width().get()
    }

    fn into_parts(self) -> (usize, impl Encode) {
        (self.limit(), self)
    }
}

/// Deferred declarations are measured only if the transport accepts a body.
pub trait Source<const EXACT: bool>: Sized {
    type Error: Into<exact::Overflow>;
    const MAX_LEN: usize = usize::MAX;

    fn try_prepare(self) -> Result<impl Prepared, Rejected<Self, Self::Error>>;
}

impl<B: exact::TryBody> Source<true> for B {
    type Error = exact::Overflow;
    const MAX_LEN: usize = B::MAX_LEN;

    fn try_prepare(self) -> Result<impl Prepared, Rejected<Self, Self::Error>> {
        exact::TryBody::try_prepare(self)
    }
}

impl<B: bounded::Body> Source<false> for B {
    type Error = Infallible;

    fn try_prepare(self) -> Result<impl Prepared, Rejected<Self, Self::Error>> {
        Ok(bounded::Body::prepare(self))
    }
}
