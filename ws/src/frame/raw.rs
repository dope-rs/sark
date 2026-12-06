use std::{mem::MaybeUninit, ptr};

use o3::buffer;

use crate::{frame::Frame, mask};

// SAFETY: private constructors bind an immutable payload and mask to the exact
// Plan. Header and payload initialize that stable wire length without overlap.
unsafe impl buffer::raw::Initializer for &Frame<'_> {
    fn len(&self) -> usize {
        self.wire_len()
    }

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        let dst = target.as_mut_ptr().cast::<u8>();
        let head = usize::from(self.header.width);
        let len = self.payload.len();
        let bit = u8::from(self.mask.is_some()) << 7;
        // SAFETY: the storage owner admitted the header, optional key and payload
        // before lending this exclusive destination, disjoint from the payload.
        unsafe {
            dst.write(self.header.first);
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
            match self.mask {
                Some(bytes) => {
                    body.cast::<[u8; 4]>().write(bytes);
                    mask::raw::xor::<false>(
                        u32::from_ne_bytes(bytes),
                        body.add(4),
                        self.payload.as_ptr(),
                        len,
                    );
                }
                None => ptr::copy_nonoverlapping(self.payload.as_ptr(), body, len),
            }
        }
    }
}
