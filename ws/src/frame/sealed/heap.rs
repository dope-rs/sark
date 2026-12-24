use crate::frame;

#[derive(Default)]
pub(crate) struct Heap {
    data: Vec<u8>,
    high: u64,
}

impl Heap {
    pub(crate) const fn size(&self) -> usize {
        self.data.len()
    }

    pub(crate) fn push(&mut self, bytes: &[u8], mask: &mut frame::Mask, most: usize) {
        const PAGE: usize = 64 << 10;
        let from = self.data.len();
        let need = from + bytes.len();
        if need > self.data.capacity() {
            let double = 2 * self.data.capacity();
            let room = need.max(double.max(PAGE).min(most));
            self.data.reserve_exact(room - from);
        }
        self.data.resize(need, 0);
        self.high |= mask.copy(bytes, &mut self.data[from..]);
    }

    pub(crate) fn bytes(self) -> Vec<u8> {
        self.data
    }

    pub(crate) fn text(self) -> Result<String, crate::Close> {
        use crate::frame::sealed::HIGH;
        if self.high & HIGH == 0 {
            // SAFETY: high ors every byte of the data
            Ok(unsafe { String::from_utf8_unchecked(self.data) })
        } else {
            Ok(String::from_utf8(self.data)?)
        }
    }
}
