use o3::buffer::write::Sink;
use sark_core::http::field::metadata::hpack::huffman::{CODES, decoder::Error};

#[derive(Debug)]
pub struct Reject;

impl Sink for Reject {
    type Error = u8;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), u8> {
        bytes.first().copied().map_or(Ok(()), Err)
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), u8> {
        for bytes in slices {
            self.write_slice(bytes)?;
        }
        Ok(())
    }
}

pub const AUTHORITY: &[u8] = b"www.example.com";
pub const AUTHORITY_ENCODED: &[u8] = &[
    0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff,
];
pub const PREFIX: &[u8] = b"prefix";
pub const RETAINED: &[u8] = b"a retained huffman value with a stable final owner";
pub const LONG: &[u8] = b"output longer than the reservation";
pub const INVALID: &[u8] = &[0x1c, 0x64, 0xff, 0xff, 0xff, 0xfc];
pub const BAD_TAILS: &[&[u8]] = &[
    &[0xff],
    &[0x00],
    &[0xff, 0xff, 0xff, 0xfc],
    &[0xff, 0xff, 0xff, 0xff],
];

pub trait Reference {
    fn try_decode(&self) -> Result<Vec<u8>, Error>;
}

impl Reference for [u8] {
    fn try_decode(&self) -> Result<Vec<u8>, Error> {
        let mut out = Vec::new();
        let mut prefix = 0u32;
        let mut width = 0u8;
        for &byte in self {
            'bit: for left in (0..8).rev() {
                prefix = (prefix << 1) | u32::from((byte >> left) & 1);
                width += 1;
                for (symbol, &(code, code_len)) in CODES.iter().enumerate() {
                    if code_len < width || code >> (code_len - width) != prefix {
                        continue;
                    }
                    if code_len == width {
                        out.push(u8::try_from(symbol).map_err(|_| Error)?);
                        prefix = 0;
                        width = 0;
                    }
                    continue 'bit;
                }
                return Err(Error);
            }
        }
        (width <= 7 && prefix == (1u32 << width) - 1)
            .then_some(out)
            .ok_or(Error)
    }
}
