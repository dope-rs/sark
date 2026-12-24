pub(super) const SLOTS: usize = 128;
pub(super) const NONE: u8 = u8::MAX;

#[derive(Clone, Copy)]
pub(super) struct Word {
    head: u64,
    tail: u64,
    pub(super) len: usize,
}

#[derive(Clone, Copy)]
pub(super) struct Label {
    pub(super) word: Word,
    pub(super) name: &'static str,
    pub(super) next: u8,
}

impl Word {
    #[inline(always)]
    pub(super) const fn new(text: &[u8], from: usize, end: usize) -> Self {
        let len = end.saturating_sub(from);
        let head = Self::load(text, from);
        let (head, tail) = if len > 8 {
            (head, Self::load(text, end - 8))
        } else {
            (head.unbounded_shl(64 - 8 * len as u32), 0)
        };
        Self { head, tail, len }
    }

    #[inline(always)]
    const fn load(text: &[u8], from: usize) -> u64 {
        let rest = match text.split_at_checked(from) {
            Some((_, rest)) => rest,
            None => &[],
        };
        match rest.first_chunk() {
            Some(word) => u64::from_le_bytes(*word),
            None => Self::short(rest),
        }
    }

    #[inline(never)]
    const fn short(rest: &[u8]) -> u64 {
        let mut word = 0;
        let mut at = rest.len();
        while at > 0 {
            at -= 1;
            word = word << 8 | rest[at] as u64;
        }
        word
    }

    #[inline(always)]
    pub(super) const fn slot(self, seed: u64) -> usize {
        let mixed = self.head ^ self.tail.rotate_left(29) ^ self.len as u64;
        (mixed.wrapping_mul(seed) >> 57) as usize
    }

    #[inline(always)]
    pub(super) const fn is_same(self, other: Self) -> bool {
        (self.head ^ other.head) | (self.tail ^ other.tail) | (self.len ^ other.len) as u64 == 0
    }
}
