use std::{mem::MaybeUninit, num::NonZero, slice};

use crate::payload::response::{Encode, Encoded};
use o3::buffer::{
    storage,
    write::{self, consume},
};

/// # Safety
/// The stable limit matches into_parts. Successful writes return the initialized prefix length.
/// EXACT_MAX requires a nonzero limit within the bound. Exact success initializes and returns that limit.
pub unsafe trait Prepared: Sized {
    const EXACT_MAX: Option<NonZero<usize>> = None;

    fn limit(&self) -> usize;
    fn into_parts(self) -> (usize, impl Encode);

    fn build(self) -> Result<storage::Owned, storage::BuildError<consume::Error>> {
        let limit = self.limit();
        // SAFETY: the consumed preparation retains its limit.
        unsafe { self.build_bound(limit) }
    }

    /// # Safety
    /// `limit` is the admitted limit of this unchanged preparation.
    unsafe fn build_bound(
        self,
        limit: usize,
    ) -> Result<storage::Owned, storage::BuildError<consume::Error>> {
        use o3::buffer::raw::Target as _;

        let mut owner = storage::Owned::try_with(limit)?;
        // SAFETY: the fresh allocation owns exactly this exclusive capacity.
        let target = unsafe { slice::from_raw_parts_mut(owner.as_mut_ptr().cast(), limit) };
        // SAFETY: the capacity is the original preparation's limit.
        let len = unsafe { self.write_bound(target) }?;
        // SAFETY: the write initialized this prefix and released the target borrow.
        unsafe { owner.set_len(len) };
        Ok(owner)
    }
    /// # Safety
    /// The target is the admitted extent of this unchanged preparation's limit.
    unsafe fn write_bound(
        self,
        target: &mut [MaybeUninit<u8>],
    ) -> Result<usize, storage::BuildError<consume::Error>> {
        // SAFETY: the target admits this unchanged preparation.
        if let Some(len) = unsafe { self.write_ref(target) } {
            return Ok(len);
        }
        Encoded::<false>.write(self.into_parts().1, write::raw::Slice::uninit(target))
    }

    /// # Safety
    /// The target admits this unchanged preparation. `None` leaves it untouched.
    unsafe fn write_ref(&self, _target: &mut [MaybeUninit<u8>]) -> Option<usize> {
        None
    }

    /// # Safety
    /// The target is the admitted extent of this unchanged preparation's limit.
    unsafe fn write_exact(
        self,
        target: &mut [MaybeUninit<u8>],
    ) -> Result<usize, storage::BuildError<consume::Error>> {
        Encoded::<true>.write(self.into_parts().1, write::raw::Slice::uninit(target))
    }
}

// SAFETY: consuming this pair preserves its original extent.
unsafe impl<B: Encode> Prepared for (usize, B) {
    fn limit(&self) -> usize {
        self.0
    }

    fn into_parts(self) -> (usize, impl Encode) {
        self
    }
}

pub struct Bounded<T>(pub T);

impl<T: write::raw::Bounded> Encode for Bounded<T> {
    fn encode<W: write::Init<Error = consume::Error>>(
        self,
        out: &mut W,
    ) -> Result<(), consume::Error> {
        out.bounded(self.0)
    }
}

// SAFETY: the unchanged bounded body retains the extent supplied by its limit.
unsafe impl<T: write::raw::Bounded> Prepared for Bounded<T> {
    fn limit(&self) -> usize {
        self.0.limit()
    }

    fn into_parts(self) -> (usize, impl Encode) {
        (self.limit(), self)
    }

    unsafe fn write_ref(&self, target: &mut [MaybeUninit<u8>]) -> Option<usize> {
        // SAFETY: the target admits this unchanged bounded body.
        Some(unsafe { write::raw::Cursor::write_bound(&self.0, target) })
    }
}
