use crate::{Code, message};
use o3::buffer;
use std::{mem::MaybeUninit, slice};

/// # Safety
/// A successful write initializes the entire admitted destination.
pub unsafe trait Payload {
    fn size(&self) -> usize;

    /// # Safety
    /// The exclusive destination has the size admitted for this unchanged value.
    unsafe fn write(self, target: &mut [MaybeUninit<u8>]) -> Result<(), Code>;
}

// SAFETY: Initializer guarantees initialization of the complete admitted buffer.
unsafe impl<I: buffer::raw::Initializer> Payload for I {
    fn size(&self) -> usize {
        self.len()
    }

    unsafe fn write(self, target: &mut [MaybeUninit<u8>]) -> Result<(), Code> {
        unsafe { self.initialize(target) };
        Ok(())
    }
}

// SAFETY: success requires the bounded writer to have consumed the whole destination.
unsafe impl<M: prost::Message> Payload for &super::Protobuf<M> {
    fn size(&self) -> usize {
        self.0.encoded_len()
    }

    unsafe fn write(self, mut target: &mut [MaybeUninit<u8>]) -> Result<(), Code> {
        self.0.encode_raw(&mut target);
        if target.is_empty() {
            Ok(())
        } else {
            Err(Code::Internal)
        }
    }
}

// SAFETY: the immutable frame keeps exactly its admitted byte partition live.
unsafe impl Payload for &message::Frame<'_> {
    fn size(&self) -> usize {
        self.len()
    }

    unsafe fn write(self, target: &mut [MaybeUninit<u8>]) -> Result<(), Code> {
        // SAFETY: the immutable partition covers the entire admitted, disjoint destination.
        unsafe { buffer::raw::IteratorExt::copy_to(self.chunks(), target.as_mut_ptr().cast()) };
        Ok(())
    }
}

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
    value: impl Payload,
    target: *mut MaybeUninit<u8>,
    len: u32,
) -> Result<(), Code> {
    // SAFETY: admission retained disjoint header and body storage for this exact source.
    unsafe {
        value.write(slice::from_raw_parts_mut(
            target.add(message::HEADER_LEN),
            len as usize,
        ))?;
        target
            .cast::<[u8; message::HEADER_LEN]>()
            .write(message::Frame::header(message::Compression::Plain, len));
    }
    Ok(())
}
