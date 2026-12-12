use std::mem::MaybeUninit;

use o3::buffer;

use crate::{frame::Frame, mask};

unsafe impl buffer::raw::Initializer for &Frame<'_> {
    fn len(&self) -> usize {
        self.wire_len()
    }

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        unsafe { write(self, target.as_mut_ptr().cast()) };
    }
}

/// # Safety
/// `dst` must hold this frame's complete wire bytes, exclusively and
/// without overlapping its payload.
pub(super) unsafe fn write(frame: &Frame<'_>, dst: *mut u8) {
    let head = usize::from(frame.header.width);
    let len = frame.payload.len();
    let bit = u8::from(frame.mask.is_some()) << 7;
    // SAFETY: the frame retains its admitted header width, mask and payload.
    unsafe {
        dst.write(frame.header.first);
        if head == 2 {
            dst.add(1).write(bit | len as u8);
        } else if head == 4 {
            dst.add(1).write(bit | 126);
            dst.add(2)
                .cast::<u16>()
                .write_unaligned((len as u16).to_be());
        } else {
            dst.add(1).write(bit | 127);
            dst.add(2)
                .cast::<u64>()
                .write_unaligned((len as u64).to_be());
        }
        let body = dst.add(head);
        match frame.mask {
            Some(bytes) => {
                body.cast::<[u8; 4]>().write(bytes);
                mask::raw::xor::<false>(
                    u32::from_ne_bytes(bytes),
                    body.add(4),
                    frame.payload.as_ptr(),
                    len,
                );
            }
            None => body.copy_from_nonoverlapping(frame.payload.as_ptr(), len),
        }
    }
}
