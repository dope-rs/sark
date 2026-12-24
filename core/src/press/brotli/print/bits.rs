use crate::press::brotli::{print::trees, table};
use o3::data::bytes::write;

/// bytes for every letter in its longest code
pub(super) const ROOM: usize = (table::LETTERS * trees::WIDTH / 8).next_power_of_two();

#[derive(Clone, Copy, Default)]
pub(super) struct Run {
    pub(super) text: u64,
    pub(super) width: u32,
}

impl From<u32> for Run {
    #[inline(always)]
    fn from(cell: u32) -> Self {
        Self {
            text: u64::from(cell >> 8),
            width: cell & 255,
        }
    }
}

impl Run {
    #[inline(always)]
    pub(super) const fn put(&mut self, code: u64, width: u32) {
        self.text |= code.wrapping_shl(self.width);
        self.width += width;
    }

    #[inline(always)]
    pub(super) fn cell(&mut self, cell: u32) {
        let Self { text, width } = cell.into();
        self.put(text, width);
    }

    #[inline(always)]
    pub(super) const fn lay(self, out: &mut write::Packer<'_, '_>) {
        out.put(self.text, self.width);
    }
}

#[inline(always)]
pub(super) fn read(out: &[u8; ROOM + 8], from: u32) -> u64 {
    let at = (from >> 3) as usize % ROOM;
    let word = out[at..]
        .first_chunk()
        .map_or(0, |eight| u64::from_le_bytes(*eight));
    word >> (from & 7)
}
