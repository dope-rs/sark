use std::{mem::MaybeUninit, num::NonZero, ptr::NonNull};

use o3::{
    alloc,
    buffer::{self, pool, pool::state},
};

use crate::payload::{
    compress::{Backing, Capacity, Frozen},
    crc32::Engine,
};

const HEADER: [u8; 10] = [0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff];
const TRAILER: usize = 8;
pub(super) const FRAMING: usize = HEADER.len() + TRAILER;

pub(super) const fn wire_len(member: &Frozen) -> Capacity {
    // SAFETY: write freezes only complete nonempty members within the fixed slot.
    unsafe { Capacity::from_proven(member.0.len() as u32) }
}

unsafe extern "C" {
    fn malloc(size: usize) -> *mut std::ffi::c_void;
    fn free(ptr: *mut std::ffi::c_void);
}

pub(super) struct Codec {
    compressor: NonNull<libdeflate_sys::libdeflate_compressor>,
    crc: Engine,
}

impl Codec {
    pub(super) fn try_new() -> Result<Self, alloc::Error> {
        let options = libdeflate_sys::libdeflate_options {
            sizeof_options: size_of::<libdeflate_sys::libdeflate_options>(),
            malloc_func: Some(malloc),
            free_func: Some(free),
        };
        // SAFETY: libdeflate copies the allocator pair and accepts level 1.
        let codec =
            NonNull::new(unsafe { libdeflate_sys::libdeflate_alloc_compressor_ex(1, &options) })
                .ok_or(alloc::Error::Exhausted)?;
        Ok(Self {
            compressor: codec,
            crc: Engine::new(),
        })
    }

    /// # Safety
    /// The output has at least the admitted capacity.
    unsafe fn try_write(
        &mut self,
        src: &[u8],
        limit: Capacity,
        out: &mut [MaybeUninit<u8>],
    ) -> Option<NonZero<usize>> {
        // SAFETY: Capacity covers both framing parts and fits the output.
        let (header, body) = unsafe { out.split_at_mut_unchecked(HEADER.len()) };
        let room = unsafe { limit.into_usize().unchecked_sub(FRAMING) };
        // SAFETY: the borrows are disjoint and room leaves the trailer within the output.
        let wrote = unsafe {
            libdeflate_sys::libdeflate_deflate_compress(
                self.compressor.as_ptr(),
                src.as_ptr().cast(),
                src.len(),
                body.as_mut_ptr().cast(),
                room,
            )
        };
        let wrote = NonZero::new(wrote)?;
        header.write_copy_of_slice(&HEADER);
        // SAFETY: a nonzero native result fits room, leaving the trailer inside body.
        let trailer = unsafe { body.get_unchecked_mut(wrote.get()..wrote.get() + TRAILER) };
        trailer[..4].write_copy_of_slice(&self.crc.checksum(src).to_le_bytes());
        trailer[4..].write_copy_of_slice(&(src.len() as u32).to_le_bytes());
        // SAFETY: the initialized length fits the admitted capacity and is nonzero.
        Some(unsafe { NonZero::new_unchecked(wrote.get() + FRAMING) })
    }
}

pub(super) fn write(
    codec: &mut Codec,
    src: &[u8],
    limit: Capacity,
    mut slot: pool::Span<Backing, pool::Owned, state::Uninit>,
) -> Option<Frozen> {
    // SAFETY: this fresh slot exclusively owns its full fixed-capacity buffer.
    let out = unsafe { buffer::raw::Target::spare(&mut slot) };
    // SAFETY: the admitted limit fits the full capacity of this slot.
    let written = unsafe { codec.try_write(src, limit, out) }?;
    // SAFETY: this exact prefix was initialized by the codec.
    unsafe { buffer::raw::Target::complete(&mut slot, written.get()) };
    Some(Frozen(slot.freeze()))
}

impl Drop for Codec {
    fn drop(&mut self) {
        // SAFETY: this is the unique pointer returned by alloc_compressor_ex.
        unsafe { libdeflate_sys::libdeflate_free_compressor(self.compressor.as_ptr()) };
    }
}
