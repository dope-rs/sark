#[derive(Clone, Copy)]
pub(crate) struct Mask(u32);

impl Mask {
    pub(crate) const fn new(key: [u8; 4]) -> Self {
        Self(u32::from_le_bytes(key))
    }

    pub(super) const fn after(self, count: usize) -> Self {
        Self(self.0.rotate_right(8 * (count as u32 & 3)))
    }

    pub(super) const fn wide(self) -> u64 {
        self.0 as u64 | (self.0 as u64) << 32
    }

    /// where it lies; the bits of all its letters in one word
    pub(crate) fn strip(&mut self, bytes: &mut [u8]) -> u64 {
        let key = self.wide();
        *self = self.after(bytes.len());
        let mut high = 0;
        let (words, tail) = bytes.as_chunks_mut();
        for word in words {
            let bare = u64::from_le_bytes(*word) ^ key;
            high |= bare;
            *word = bare.to_le_bytes();
        }
        for (byte, key) in tail.iter_mut().zip(key.to_le_bytes()) {
            *byte ^= key;
            high |= u64::from(*byte);
        }
        high
    }

    pub(crate) fn copy(&mut self, from: &[u8], to: &mut [u8]) -> u64 {
        let key = self.wide();
        *self = self.after(from.len());
        let mut high = 0;
        let (words, tail) = from.as_chunks();
        let (places, rest) = to.as_chunks_mut();
        for (word, place) in words.iter().zip(places) {
            let word = u64::from_le_bytes(*word) ^ key;
            high |= word;
            *place = word.to_le_bytes();
        }
        for ((byte, place), key) in tail.iter().zip(rest).zip(key.to_le_bytes()) {
            *place = byte ^ key;
            high |= u64::from(*place);
        }
        high
    }
}
