use crate::message;
use o3::buffer::{self, write};

pub(super) fn replace(target: &mut impl buffer::raw::Target, message: &impl prost::Message) {
    target.truncate(0);
    // SAFETY: BufMut writes or advances over initialized bytes in this exclusive suffix.
    let mut rest = unsafe { target.spare() };
    let capacity = rest.len();
    message.encode_raw(&mut rest);
    let written = capacity - rest.len();
    // SAFETY: the slice writer consumed exactly this initialized prefix of the same target.
    unsafe { target.set_len(written) };
}

/// # Safety
/// The empty body was reserved for this initializer's exact length, which fits u32.
pub(crate) unsafe fn frame(
    value: impl buffer::raw::Initializer,
    mut target: write::raw::Slice<'_, &mut u32, u32>,
) -> [u8; message::HEADER_LEN] {
    // SAFETY: only this initializer's bytes are published through the writer's count.
    let (count, body) = unsafe { target.spare_parts() };
    // SAFETY: the caller retained the initializer's complete disjoint output.
    unsafe { value.initialize(body) };
    *count = body.len() as u32;
    message::Frame::header(message::Compression::Plain, *count)
}
