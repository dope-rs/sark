pub(crate) mod raw;

use std::fmt::NumBuffer;

pub const PAIRS: [[u8; 2]; 100] = {
    let mut pairs = [[0; 2]; 100];
    let mut value = 0;
    while value < pairs.len() {
        pairs[value] = [b'0' + (value / 10) as u8, b'0' + (value % 10) as u8];
        value += 1;
    }
    pairs
};

pub(crate) const fn decimal_length(length: usize) -> ([u8; 20], usize) {
    let mut digits = [0; 20];
    let start = 20 - raw::write(length as u64, &mut digits).len();
    (digits, start)
}

pub trait Wire<B> {
    /// Returns the decimal bytes, preserving any padding in a byte array.
    fn decimal(self, buf: &mut B) -> &[u8];
}

impl Wire<[u8; 10]> for u32 {
    fn decimal(self, buf: &mut [u8; 10]) -> &[u8] {
        raw::write(u64::from(self), buf)
    }
}

impl Wire<[u8; 20]> for usize {
    fn decimal(self, buf: &mut [u8; 20]) -> &[u8] {
        raw::write(self as u64, buf)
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

const _: () = assert!(usize::BITS <= u64::BITS);
