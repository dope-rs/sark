use core::num::NonZero;

use crate::h1::chunk::{Boundary, Fragment, trailer};

pub(super) mod state;

/// Output selection for the shared framing machine. Whole scans continue at
/// data boundaries; fragment decodes retain each narrowed transition result.
pub(in crate::h1) trait Mode<'input>: Sized {
    fn data(consumed: NonZero<usize>, bytes: &'input [u8], boundary: Boundary) -> Option<Self>;

    fn pending(input: &'input [u8], consumed: usize) -> Self;

    fn trailer(pending: trailer::Pending<'input>) -> Option<Self>;

    fn complete(input: &'input [u8], consumed: NonZero<usize>, bytes: &'input [u8]) -> Self;

    fn finished(input: &'input [u8]) -> Self;
}

impl<'input, T: From<trailer::Pending<'input>>> Mode<'input> for Fragment<'input, T> {
    fn data(consumed: NonZero<usize>, bytes: &'input [u8], boundary: Boundary) -> Option<Self> {
        Some(Self::Data {
            consumed,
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
        Self::Complete {
            consumed,
            bytes: bytes
                .split_last_chunk::<2>()
                .map_or(&bytes[..0], |pair| pair.0),
        }
    }

    fn finished(_: &'input [u8]) -> Self {
        Self::More(0)
    }
}
