use o3::base::marker::ThreadBound;

mod enabled;
mod table;

const POLYNOMIAL: u32 = 0xedb8_8320;

cfg_select! {
    target_arch = "aarch64" => {
        mod aarch64;
        use aarch64::Kernel;
    }
    target_arch = "x86_64" => {
        mod x86_64;
        use x86_64::Kernel;
    }
    _ => {
        mod scalar;
        use scalar::Kernel;
    }
}

#[derive(Clone, Debug)]
pub(in crate::http::payload) struct Engine {
    enabled: Option<enabled::Enabled>,
    _thread: ThreadBound,
}

impl Engine {
    pub(in crate::http::payload) fn new() -> Self {
        Self {
            enabled: enabled::Enabled::admit(),
            _thread: ThreadBound::NEW,
        }
    }

    pub(in crate::http::payload) fn checksum(&self, bytes: &[u8]) -> u32 {
        !self.update(u32::MAX, bytes)
    }

    pub(in crate::http::payload) fn update(&self, value: u32, bytes: &[u8]) -> u32 {
        match &self.enabled {
            Some(enabled) => Kernel::update(enabled, value, bytes),
            None => table::update(value, bytes),
        }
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
