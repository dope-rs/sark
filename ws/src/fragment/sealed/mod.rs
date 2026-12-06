use std::mem;

use o3::alloc;

use crate::fragment::Buffer;

pub(super) mod text;

pub(super) struct Append<'state, 'payload> {
    buffer: &'state mut Buffer,
    data: &'payload [u8],
}

impl<'state, 'payload> Append<'state, 'payload> {
    pub(super) fn try_new(
        buffer: &'state mut Buffer,
        data: &'payload [u8],
    ) -> Result<Self, alloc::Error> {
        alloc::VecExt::try_reserve(&mut buffer.payload, data.len())?;
        Ok(Self { buffer, data })
    }

    pub(super) fn commit(self) -> &'state mut Buffer {
        let bytes = &mut self.buffer.payload;
        let end = bytes.len() + self.data.len();
        // SAFETY: the exclusive reservation covers this exact, disjoint suffix until commit.
        unsafe {
            bytes
                .spare_capacity_mut()
                .get_unchecked_mut(..self.data.len())
                .write_copy_of_slice(self.data);
            bytes.set_len(end);
        }
        self.buffer
    }

    pub(super) fn join(self) -> Vec<u8> {
        let buffer = self.commit();
        buffer.opcode = None;
        mem::take(&mut buffer.payload)
    }
}
