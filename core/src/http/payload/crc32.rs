//! Streaming IEEE CRC32 with one CPU admission per hasher.
//!
//! Bytes enter least-significant bit first under polynomial `0xedb88320`.
//! The register starts at all ones and is complemented only when finalized.

use crate::http::payload::sealed::crc::Engine;

/// An IEEE CRC32 register retaining its admitted instruction set.
/// Cloning retains that admission and copies the independent register.
#[derive(Clone, Debug)]
pub struct Hasher {
    value: u32,
    engine: Engine,
}

impl Hasher {
    pub fn new() -> Self {
        Self {
            value: u32::MAX,
            engine: Engine::new(),
        }
    }

    /// Appends bytes without changing the initial or final XOR convention.
    pub fn update(&mut self, bytes: &[u8]) {
        self.value = self.engine.update(self.value, bytes);
    }

    pub const fn finalize(self) -> u32 {
        !self.value
    }
}

impl Default for Hasher {
    fn default() -> Self {
        Self::new()
    }
}
