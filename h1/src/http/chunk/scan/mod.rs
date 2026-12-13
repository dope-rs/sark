use core::num::NonZero;
use o3::buffer::storage::NonEmpty;

use crate::http::chunk::{Fragment, trailer};
use sark_core::body::ingress::Boundary;

pub(super) mod state;

/// Output selection for the shared framing machine. Whole scans continue at
/// data boundaries; fragment decodes retain each narrowed transition result.
pub(in crate::http) trait Mode<'input>: Sized {
    fn data(
        consumed: NonZero<usize>,
        bytes: NonEmpty<&'input [u8]>,
        rest: &'input [u8],
        boundary: Boundary,
    ) -> Option<Self>;

    fn pending(input: &'input [u8], consumed: usize) -> Self;

    fn trailer(pending: trailer::Pending<'input>) -> Option<Self>;

    fn complete(input: &'input [u8], consumed: NonZero<usize>, bytes: &'input [u8]) -> Self;

    fn finished(input: &'input [u8]) -> Self {
        Self::pending(input, 0)
    }
}

impl<'input> Mode<'input> for Fragment<'input> {
    fn data(
        _: NonZero<usize>,
        bytes: NonEmpty<&'input [u8]>,
        rest: &'input [u8],
        boundary: Boundary,
    ) -> Option<Self> {
        Some(Self::Data {
            rest,
            bytes,
            boundary,
        })
    }

    fn pending(_: &'input [u8], consumed: usize) -> Self {
        Self::More(consumed)
    }

    fn trailer(pending: trailer::Pending<'input>) -> Option<Self> {
        Some(Self::Trailer(pending.into()))
    }

    fn complete(_: &'input [u8], consumed: NonZero<usize>, bytes: &'input [u8]) -> Self {
        Self::Complete { consumed, bytes }
    }
}

impl<'input> Mode<'input> for &'input [u8] {
    fn data(
        _: NonZero<usize>,
        _: NonEmpty<&'input [u8]>,
        _: &'input [u8],
        _: Boundary,
    ) -> Option<Self> {
        None
    }

    fn pending(input: &'input [u8], _: usize) -> Self {
        input
    }

    fn trailer(_: trailer::Pending<'input>) -> Option<Self> {
        None
    }

    fn complete(prefix: &'input [u8], _: NonZero<usize>, _: &'input [u8]) -> Self {
        prefix
    }

    fn finished(input: &'input [u8]) -> Self {
        &input[..0]
    }
}
