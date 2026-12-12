use o3::buffer::{
    storage,
    write::{Init as _, consume},
};

use crate::{frame, server::Single};

pub(crate) fn write_server(
    grant: Single<'_>,
    opcode: u8,
    data: &[u8],
) -> Result<(), consume::Error> {
    let (plan, mut output) = grant.into_parts();
    if data.len() != plan.wire_len - plan.header.len(plan.masked) {
        return output.try_init(&frame::Frame::server(opcode, data));
    }
    let frame = frame::Frame {
        header: frame::Header::new(opcode, true, plan.header.width),
        payload: data,
        mask: None,
    };
    // SAFETY: the consuming grant retains the complete plan's initially reserved
    // output. This matching payload and unmasked header fit that extent.
    unsafe {
        let (used, spare) = output.spare_parts();
        frame::raw::write(&frame, spare.as_mut_ptr().cast());
        *used += frame.wire_len();
    }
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
