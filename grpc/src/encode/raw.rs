use std::{mem, mem::MaybeUninit};

use prost::bytes::{BufMut, buf::UninitSlice};

struct Buffer<'a> {
    output: &'a mut [MaybeUninit<u8>],
}

/// # Safety
/// Output is an exclusive uninitialized suffix large enough for this unchanged message.
pub unsafe fn encode<M: prost::Message>(message: &M, output: &mut [MaybeUninit<u8>]) -> usize {
    let capacity = output.len();
    let mut buffer = Buffer { output };
    message.encode_raw(&mut buffer);
    capacity - buffer.output.len()
}

// SAFETY: only advance_mut consumes the exclusive suffix; its caller initializes it.
unsafe impl BufMut for Buffer<'_> {
    fn remaining_mut(&self) -> usize {
        self.output.len()
    }

    unsafe fn advance_mut(&mut self, count: usize) {
        let count = count.min(self.output.len());
        let (_, rest) = mem::take(&mut self.output).split_at_mut(count);
        self.output = rest;
    }

    fn chunk_mut(&mut self) -> &mut UninitSlice {
        UninitSlice::uninit(self.output)
    }
}
