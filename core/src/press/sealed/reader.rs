use crate::press;
use std::ptr;

pub(in crate::press) struct Reader(ptr::NonNull<libdeflate_sys::libdeflate_decompressor>);

impl Reader {
    pub(in crate::press) fn new() -> Option<Self> {
        // SAFETY: a constructor without conditions, null when memory is short
        ptr::NonNull::new(unsafe {
            use libdeflate_sys::libdeflate_alloc_decompressor;
            libdeflate_alloc_decompressor()
        })
        .map(Self)
    }

    pub(in crate::press) fn read(
        &mut self,
        body: &[u8],
        room: usize,
        out: &mut Vec<u8>,
    ) -> Result<Option<usize>, press::Fault> {
        use libdeflate_sys::{
            libdeflate_result_LIBDEFLATE_INSUFFICIENT_SPACE, libdeflate_result_LIBDEFLATE_SUCCESS,
        };
        let (mut used, mut count) = (0, 0);
        let room = &mut out.spare_capacity_mut()[..room];
        // SAFETY: both slices are valid for their lengths, the engine says how much it read and wrote
        let result = unsafe {
            use libdeflate_sys::libdeflate_gzip_decompress_ex;
            libdeflate_gzip_decompress_ex(
                self.0.as_ptr(),
                body.as_ptr().cast(),
                body.len(),
                room.as_mut_ptr().cast(),
                room.len(),
                &mut used,
                &mut count,
            )
        };
        if result == libdeflate_result_LIBDEFLATE_INSUFFICIENT_SPACE {
            return Ok(None);
        }
        if result != libdeflate_result_LIBDEFLATE_SUCCESS {
            return Err(press::Fault::Broken);
        }
        // SAFETY: the engine has written so many bytes behind the old end
        unsafe { out.set_len(out.len() + count) };
        Ok(Some(used))
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        // SAFETY: made by `new` and freed once
        unsafe {
            use libdeflate_sys::libdeflate_free_decompressor;
            libdeflate_free_decompressor(self.0.as_ptr())
        }
    }
}
