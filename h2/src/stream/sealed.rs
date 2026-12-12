use core::num::NonZero;

use o3::{base::num::bounded, depot::map::keyed::exact};

use crate::stream;

pub(super) fn parts(
    word: exact::Stored<stream::Key>,
) -> (NonZero<u32>, bounded::raw::U32<0, { u32::MAX - 1 }>) {
    let word = word.get().get();
    unsafe {
        (
            NonZero::new_unchecked((word >> 32) as u32),
            bounded::raw::U32::from_proven(word as u32),
        )
    }
}
