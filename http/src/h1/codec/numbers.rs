use core::fmt::NumBuffer;
use o3::{base::num::bounded, buffer::write::Digits};

pub const PAIRS: [[u8; 2]; 100] = Digits::PAIRS;

pub(crate) const fn decimal_length(length: usize) -> ([u8; 20], usize) {
    let mut digits = [0; 20];
    let start = 20 - Digits::write_len(length, &mut digits).len();
    (digits, start)
}

pub trait Wire<B> {
    /// Returns the decimal bytes, preserving any padding in a byte array.
    fn decimal(self, buf: &mut B) -> &[u8];
}

impl Wire<[u8; 10]> for u32 {
    fn decimal(self, buf: &mut [u8; 10]) -> &[u8] {
        Digits::write_u32(self, buf)
    }
}

impl Wire<[u8; 20]> for usize {
    fn decimal(self, buf: &mut [u8; 20]) -> &[u8] {
        Digits::write_len(self, buf)
    }
}

impl Wire<NumBuffer<u64>> for u64 {
    fn decimal(self, digits: &mut NumBuffer<u64>) -> &[u8] {
        if self < 100 {
            let pair = &PAIRS[self as usize];
            if self < 10 { &pair[1..] } else { pair }
        } else {
            self.format_into(digits).as_bytes()
        }
    }
}

impl<const MIN: u32, const MAX: u32> Wire<NumBuffer<u64>> for bounded::raw::NonZeroU32<MIN, MAX> {
    fn decimal(self, digits: &mut NumBuffer<u64>) -> &[u8] {
        if const { MAX < 100 } {
            let pair = Digits::pair(self, &PAIRS);
            if self.get() < 10 { &pair[1..] } else { pair }
        } else {
            u64::from(self.get()).decimal(digits)
        }
    }
}
