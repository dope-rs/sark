pub(super) const MOST: usize = 128;

/// a text in Huffman's code, ones behind it to the end of its byte
#[derive(Clone, Copy, Debug)]
pub(super) struct Code {
    pub(super) text: [u8; MOST],
    bits: u16,
}

impl Code {
    pub(super) const NONE: Self = Self {
        text: [0; MOST],
        bits: 0,
    };

    pub(super) const fn new(mut text: [u8; MOST], bits: usize) -> Self {
        if !bits.is_multiple_of(8) {
            text[bits / 8] |= 0xff >> (bits % 8);
        }
        Self {
            text,
            bits: bits as u16,
        }
    }

    pub(super) const fn bits(&self) -> usize {
        self.bits as usize
    }

    const fn bare(&self, at: usize) -> u8 {
        let left = self.bits().saturating_sub(8 * at);
        self.text[at] & !0xffu8.unbounded_shr(left as u32)
    }

    pub(super) const fn is_before(&self, other: &Self) -> bool {
        let mut at = 0;
        while at < MOST {
            if self.bare(at) != other.bare(at) {
                return self.bare(at) < other.bare(at);
            }
            at += 1;
        }
        self.bits < other.bits
    }

    /// does `other` begin with it
    pub(super) const fn is_head(&self, other: &Self) -> bool {
        let mut at = 0;
        while 8 * at < self.bits() {
            let mask = !0xffu8.unbounded_shr((self.bits() - 8 * at) as u32);
            if (self.text[at] ^ other.text[at]) & mask != 0 {
                return false;
            }
            at += 1;
        }
        self.bits <= other.bits
    }
}
