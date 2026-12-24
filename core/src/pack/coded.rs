#[derive(Clone, Copy, Debug)]
pub struct Coded<'a> {
    text: &'a [u8],
    last: u64,
}

impl<'a> Coded<'a> {
    pub fn new(text: &'a [u8]) -> Self {
        let last = match text.last_chunk() {
            Some(last) => u64::from_be_bytes(*last),
            None => {
                use o3::proof::range::Slice;
                let word = Slice::<16>::prefix(text).word(0) as u64;
                word.swap_bytes()
                    .unbounded_shr(u64::BITS - 8 * text.len() as u32)
            }
        };
        Self { text, last }
    }

    pub const fn end(self) -> usize {
        8 * self.text.len()
    }

    #[inline(always)]
    pub const fn ends(self, left: usize) -> u64 {
        !self.last << (64usize.wrapping_sub(left) & 63)
    }

    pub fn bits(self, from: usize) -> u64 {
        let left = self.end().saturating_sub(from);
        if left < 64 {
            return self.last << 1 << (!left & 63) | u64::MAX >> left;
        }
        let word = self.text.get(from / 8..).and_then(<[u8]>::first_chunk);
        u64::from_be_bytes(*word.unwrap_or(&[0xff; 8])) << (from % 8)
    }
}
