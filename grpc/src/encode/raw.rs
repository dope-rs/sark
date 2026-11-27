use std::{mem, mem::MaybeUninit};

use o3::buffer::raw::Length;
use prost::bytes::{BufMut, buf::UninitSlice};

struct Buffer<'a, L> {
    len: &'a mut L,
    output: &'a mut [MaybeUninit<u8>],
}

/// # Safety
/// Count and suffix are disjoint parts of the same exclusive writer. Their total
/// extent fits L; its existing prefix is initialized and retained by the owner.
pub(crate) unsafe fn encode<M: prost::Message, L: Length>(
    message: &M,
    (len, output): (&mut L, &mut [MaybeUninit<u8>]),
) {
    message.encode_raw(&mut Buffer { len, output });
}

// SAFETY: the remaining slice is exclusively borrowed. Only advance_mut consumes
// it, and that unsafe caller must initialize every consumed byte.
unsafe impl<L: Length> BufMut for Buffer<'_, L> {
    fn remaining_mut(&self) -> usize {
        self.output.len()
    }

    unsafe fn advance_mut(&mut self, count: usize) {
        let count = count.min(self.output.len());
        let (_, rest) = mem::take(&mut self.output).split_at_mut(count);
        self.output = rest;
        *self.len = L::from_usize(self.len.into_usize() + count);
    }

    fn chunk_mut(&mut self) -> &mut UninitSlice {
        UninitSlice::uninit(self.output)
    }
}
