/// # Safety
/// `out` must admit two writable bytes and `value` must be below 100.
pub(crate) const unsafe fn pair(out: *mut u8, value: usize) {
    // SAFETY: the caller supplies both ranges; a byte pair has alignment one.
    unsafe {
        out.cast::<[u8; 2]>()
            .write(*super::PAIRS.as_ptr().add(value))
    };
}

pub(super) const fn write<const N: usize>(value: u64, buf: &mut [u8; N]) -> &[u8] {
    const { assert!(N == 10 || N == 20) };
    // SAFETY: the fixed buffer covers the value's host integer domain.
    let start =
        unsafe { write_at::<false>(value, buf.as_mut_ptr(), N, N == 10 || usize::BITS <= 32) };
    // SAFETY: start only moved across the suffix just written in this array.
    unsafe { buf.split_at_unchecked(start).1 }
}

/// # Safety
/// The writable range covers the decimal width. Narrow values fit u32 and short values are below 100.
const unsafe fn write_at<const SHORT: bool>(
    mut value: u64,
    out: *mut u8,
    mut start: usize,
    narrow: bool,
) -> usize {
    while !SHORT && value >= 100 {
        let (rem, next) = if narrow {
            let word = value as u32;
            ((word % 100) as usize, (word / 100) as u64)
        } else {
            ((value % 100) as usize, value / 100)
        };
        start -= 2;
        // SAFETY: the fixed buffer covers every digit and the remainder is below 100.
        unsafe { pair(out.add(start), rem) };
        value = next;
    }
    let single = if SHORT { start == 1 } else { value < 10 };
    if single {
        start -= 1;
        // SAFETY: the fixed buffer has room for the leading digit.
        unsafe { out.add(start).write(b'0' + value as u8) };
    } else {
        start -= 2;
        // SAFETY: the leading pair is below 100 and fits the remaining prefix.
        unsafe { pair(out.add(start), value as usize) };
    }
    start
}

use crate::payload::response::{Encode, encoded};
use core::{mem::MaybeUninit, num::NonZero};
use o3::{
    base::num::bounded,
    buffer::{self, storage, write::consume},
};

pub(super) fn short<const MIN: u32, const MAX: u32>(
    value: bounded::raw::NonZeroU32<MIN, MAX>,
    pairs: &[[u8; 2]; super::PAIRS.len()],
) -> &[u8; 2] {
    const { assert!(MAX < super::PAIRS.len() as u32) };
    // SAFETY: the retained upper bound indexes the decimal-pair table.
    unsafe { pairs.get_unchecked(value.into_usize()) }
}

pub(super) struct Digits<const SHORT: bool> {
    pub(super) value: u64,
    pub(super) width: NonZero<usize>,
}

// SAFETY: the width belongs to this unchanged decimal value.
unsafe impl<const SHORT: bool> encoded::raw::Prepared for Digits<SHORT> {
    const EXACT_MAX: Option<NonZero<usize>> = NonZero::new(super::Decimal::<SHORT>::MAX_LEN);

    fn limit(&self) -> usize {
        self.width.get()
    }

    fn into_parts(self) -> (usize, impl Encode) {
        (self.width.get(), super::Decimal(self))
    }

    unsafe fn write_exact(
        self,
        target: &mut [MaybeUninit<u8>],
    ) -> Result<usize, storage::BuildError<consume::Error>> {
        // SAFETY: the target is the admitted extent of this preparation.
        unsafe { buffer::raw::Initializer::initialize(&self, target) };
        Ok(target.len())
    }
}

// SAFETY: construction records the exact decimal width of the immutable value.
unsafe impl<const SHORT: bool> buffer::raw::Initializer for &Digits<SHORT> {
    fn len(&self) -> usize {
        self.width.get()
    }

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        // SAFETY: admission supplies the exact width and the short constructor admits values below 100.
        unsafe { write_at::<SHORT>(self.value, target.as_mut_ptr().cast(), target.len(), false) };
    }
}
