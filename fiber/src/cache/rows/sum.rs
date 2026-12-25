use std::hash;

/// two words that no peer knows, so that keys of one sum cannot be chosen
pub(crate) struct Seed([u64; 2]);

pub(crate) struct Sum {
    sum: u64,
    by: u64,
}

impl Default for Seed {
    fn default() -> Self {
        use std::hash::{BuildHasher as _, RandomState};
        let seed = RandomState::new();
        Self([0_u64, 1].map(|at| seed.hash_one(at)))
    }
}

impl hash::BuildHasher for Seed {
    type Hasher = Sum;

    #[inline]
    fn build_hasher(&self) -> Sum {
        let [sum, by] = self.0;
        Sum { sum, by }
    }
}

impl Sum {
    #[inline]
    const fn add(&mut self, word: u64) {
        let whole = (self.sum ^ word) as u128 * self.by as u128;
        self.sum = whole as u64 ^ (whole >> 64) as u64;
    }
}

impl hash::Hasher for Sum {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        use o3::proof::range::Slice;
        let (words, rest) = bytes.as_chunks::<8>();
        for word in words {
            self.add(u64::from_le_bytes(*word));
        }
        self.add(Slice::<16>::prefix(rest).word(0) as u64);
    }

    #[inline]
    fn write_usize(&mut self, count: usize) {
        self.add(count as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.sum
    }
}
