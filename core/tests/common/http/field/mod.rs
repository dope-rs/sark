use std::num::NonZero;

pub mod blocks;
pub mod dynamics;
pub mod indexing;
pub mod percent;
pub mod sections;

pub mod huffman;
pub mod storage;

pub struct Random(u64);

impl Random {
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn bytes(&mut self, bound: NonZero<usize>) -> Vec<u8> {
        let len = self.advance() % bound;
        let mut bytes = Vec::with_capacity(len);
        for _ in 0..len {
            bytes.push(b'a' + (self.advance() % 26) as u8);
        }
        bytes
    }

    pub fn advance(&mut self) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 as usize
    }
}
