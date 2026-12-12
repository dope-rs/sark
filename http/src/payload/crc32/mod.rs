//! Streaming IEEE CRC32 with one CPU admission per hasher.
//!
//! Bytes enter least-significant bit first under polynomial `0xedb88320`.
//! The register starts at all ones and is complemented only when finalized.

use o3::base::marker::ThreadBound;

mod table;

const POLYNOMIAL: u32 = 0xedb8_8320;

cfg_select! {
    target_arch = "aarch64" => {
        mod aarch64;
        use aarch64::Enabled;
    }
    target_arch = "x86_64" => {
        mod x86_64;
        use x86_64::Enabled;
    }
    _ => {
        mod scalar;
        use scalar::Enabled;
    }
}

/// An IEEE CRC32 register retaining its admitted instruction set.
/// Cloning retains that admission and copies the independent register.
#[derive(Clone, Debug)]
pub struct Hasher {
    value: u32,
    engine: Engine,
}

#[derive(Clone, Debug)]
pub(super) struct Engine {
    enabled: Option<Enabled>,
    _thread: ThreadBound,
}

impl Engine {
    pub(super) fn new() -> Self {
        Self {
            enabled: Enabled::admit(),
            _thread: ThreadBound::NEW,
        }
    }

    pub(super) fn checksum(&self, bytes: &[u8]) -> u32 {
        !self.update(u32::MAX, bytes)
    }

    fn update(&self, value: u32, bytes: &[u8]) -> u32 {
        match &self.enabled {
            Some(enabled) => enabled.update(value, bytes),
            None => table::update(value, bytes),
        }
    }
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

/// Multiplication by x^-bits modulo the reciprocal IEEE polynomial.
const fn shift(mut value: u32, mut bits: usize) -> u32 {
    while bits != 0 {
        value = (value >> 1) ^ (POLYNOMIAL & 0_u32.wrapping_sub(value & 1));
        bits -= 1;
    }
    value
}
