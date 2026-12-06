use std::num::NonZero;

use crate::source::string::{Checked, Validation};

/// Splits before the first byte requiring scalar processing. In little-endian
/// lane order, a subtraction borrow can only add matches after the first one.
pub(crate) fn split_plain<M: Validation>(input: &[u8]) -> (&[u8], &[u8]) {
    const HIGH: u64 = 0x8080_8080_8080_8080;
    const ONES: u64 = 0x0101_0101_0101_0101;
    let (words, tail) = input.as_chunks::<8>();
    let end = 'scan: {
        for (index, bytes) in words.iter().enumerate() {
            let word = u64::from_le_bytes(*bytes);
            let quote = word ^ u64::from_le_bytes([b'"'; 8]);
            let slash = word ^ u64::from_le_bytes([b'\\'; 8]);
            let low = if M::CHECK {
                word.wrapping_sub(u64::from_le_bytes([0x20; 8])) & !word
            } else {
                0
            };
            let mask = (low
                | (quote.wrapping_sub(ONES) & !quote)
                | (slash.wrapping_sub(ONES) & !slash)
                | if M::UTF8 { word } else { 0 })
                & HIGH;
            if mask != 0 {
                break 'scan index * 8 + mask.trailing_zeros() as usize / 8;
            }
        }
        let plain = tail
            .iter()
            .take_while(|&&byte| {
                !(matches!(byte, b'"' | b'\\')
                    || M::UTF8 && !byte.is_ascii()
                    || M::CHECK && byte < 0x20)
            })
            .count();
        input.len() - tail.len() + plain
    };
    // SAFETY: a nonzero word mask selects lane 0..8 of an existing word.
    // The tail count is bounded by the remaining bytes of this same slice.
    unsafe { input.split_at_unchecked(end) }
}

#[derive(Clone, Copy)]
pub(crate) struct Escape(NonZero<u8>);

impl Escape {
    /// Short forms precede the remaining control bytes, each encoded as `\u00XX`.
    const ENCODING: ([u8; 256], [u8; 176]) = {
        let mut table = [0; 256];
        let mut bytes = [0; 176];
        let short = [
            (b'"', b'"'),
            (b'\\', b'\\'),
            (b'\n', b'n'),
            (b'\r', b'r'),
            (b'\t', b't'),
            (8, b'b'),
            (12, b'f'),
        ];
        let mut index = 0;
        while index < short.len() {
            table[short[index].0 as usize] = index as u8 + 1;
            bytes[index * 2] = b'\\';
            bytes[index * 2 + 1] = short[index].1;
            index += 1;
        }
        let mut byte = 0;
        while byte < 32 {
            if table[byte] == 0 {
                table[byte] = index as u8 + 1;
                let start = 14 + (index - 7) * 6;
                bytes[start] = b'\\';
                bytes[start + 1] = b'u';
                bytes[start + 2] = b'0';
                bytes[start + 3] = b'0';
                bytes[start + 4] = b"0123456789abcdef"[byte >> 4];
                bytes[start + 5] = b"0123456789abcdef"[byte & 15];
                index += 1;
            }
            byte += 1;
        }
        (table, bytes)
    };

    pub(crate) fn split<'a>(input: &mut &'a [u8]) -> Option<(&'a [u8], Self)> {
        let (prefix, suffix) = split_plain::<Checked<false>>(input);
        let (&byte, rest) = suffix.split_first()?;
        let token = Self(NonZero::new(Self::ENCODING.0[usize::from(byte)])?);
        *input = rest;
        Some((prefix, token))
    }

    pub(crate) fn overhead(&self) -> usize {
        if self.0.get() <= 7 { 1 } else { 5 }
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        let index = usize::from(self.0.get()) - 1;
        let len = self.overhead() + 1;
        let start = if len == 2 {
            index * 2
        } else {
            14 + (index - 7) * 6
        };
        // SAFETY: the private constructor carries an index into the same constant
        // encoding; its first seven entries have two bytes and the rest have six.
        unsafe { Self::ENCODING.1.get_unchecked(start..start + len) }
    }
}
