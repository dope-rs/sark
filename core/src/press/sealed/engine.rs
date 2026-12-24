use std::ptr;

pub(crate) struct Engine(ptr::NonNull<libdeflate_sys::libdeflate_compressor>);

impl Engine {
    pub(in crate::press) fn new(level: i32) -> Option<Self> {
        // SAFETY: a constructor without conditions, null when memory is short or it knows no such level
        ptr::NonNull::new(unsafe {
            use libdeflate_sys::libdeflate_alloc_compressor;
            libdeflate_alloc_compressor(level)
        })
        .map(Self)
    }

    pub(in crate::press) fn most(&mut self, size: usize) -> usize {
        // SAFETY: a question about a length, asked of a live engine
        unsafe {
            use libdeflate_sys::libdeflate_gzip_compress_bound;
            libdeflate_gzip_compress_bound(self.0.as_ptr(), size)
        }
    }

    pub(in crate::press) fn gzip(&mut self, body: &[u8], room: &mut [u8]) -> usize {
        // SAFETY: both slices are valid for their lengths, the engine says how much it wrote
        unsafe {
            use libdeflate_sys::libdeflate_gzip_compress;
            libdeflate_gzip_compress(
                self.0.as_ptr(),
                body.as_ptr().cast(),
                body.len(),
                room.as_mut_ptr().cast(),
                room.len(),
            )
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // SAFETY: made by `new` and freed once
        unsafe {
            use libdeflate_sys::libdeflate_free_compressor;
            libdeflate_free_compressor(self.0.as_ptr())
        }
    }
}
