use crate::message;
use o3::buffer;
use std::{mem::MaybeUninit, slice};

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
/// The exclusive target holds a header followed by exactly `len` bytes for this initializer.
pub(crate) unsafe fn frame(
    value: impl buffer::raw::Initializer,
    target: *mut MaybeUninit<u8>,
    len: u32,
) {
    // SAFETY: admission retained disjoint header and body storage for this exact source.
    unsafe {
        value.initialize(slice::from_raw_parts_mut(
            target.add(message::HEADER_LEN),
            len as usize,
        ));
        target
            .cast::<[u8; message::HEADER_LEN]>()
            .write(message::Frame::header(message::Compression::Plain, len));
    }
}
