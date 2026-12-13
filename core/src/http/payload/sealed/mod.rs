use std::ptr::NonNull;

use o3::{alloc, buffer::write};

pub(super) mod crc;

unsafe extern "C" {
    fn malloc(size: usize) -> *mut std::ffi::c_void;
    fn free(ptr: *mut std::ffi::c_void);
}

pub(super) struct Codec(NonNull<libdeflate_sys::libdeflate_compressor>);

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
        Ok(Self(codec))
    }

    pub(super) fn deflate(&mut self, src: &[u8], mut body: write::raw::Slice<'_, &mut u32, u32>) {
        unsafe {
            let (count, bytes) = body.spare_parts();
            *count += libdeflate_sys::libdeflate_deflate_compress(
                self.0.as_ptr(),
                src.as_ptr().cast(),
                src.len(),
                bytes.as_mut_ptr().cast(),
                bytes.len(),
            ) as u32;
        }
    }
}

impl Drop for Codec {
    fn drop(&mut self) {
        // SAFETY: this is the unique pointer returned by alloc_compressor_ex.
        unsafe { libdeflate_sys::libdeflate_free_compressor(self.0.as_ptr()) };
    }
}
