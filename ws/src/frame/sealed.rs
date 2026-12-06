use std::borrow::BorrowMut;

use o3::buffer::{storage, write, write::consume};

use crate::frame;

pub(crate) fn try_write(
    frame: &frame::Frame<'_>,
    output: &mut write::raw::Slice<'_, impl BorrowMut<usize>>,
) -> Result<(), consume::Error> {
    let size = frame.wire_len();
    // SAFETY: the count advances only after the admitted suffix is initialized.
    let (used, spare) = unsafe { output.spare_parts() };
    consume::Error::check(size, spare.len())?;
    // SAFETY: this byte count and immutable source describe the same frame.
    unsafe { frame::raw::write(frame, spare.as_mut_ptr().cast()) };
    *used += size;
    Ok(())
}

pub(super) fn try_owned(frame: &frame::Frame<'_>) -> Result<storage::Owned, storage::AllocError> {
    use o3::buffer::raw::Target as _;

    let size = frame.wire_len();
    let mut owned = storage::Owned::try_with(size)?;
    // SAFETY: this empty, disjoint allocation holds the complete wire extent.
    // The length is published only after the frame initializes all its bytes.
    unsafe {
        frame::raw::write(frame, owned.as_mut_ptr());
        owned.complete(size);
    }
    Ok(owned)
}
