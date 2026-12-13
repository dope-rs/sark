use o3::buffer::write::Sink;

use crate::http::field::{self, base64, storage::encoded};

/// Borrowed bytes ready for standard Base64 encoding.
#[derive(Clone, Copy)]
pub struct Encoder<'a> {
    bytes: &'a [u8],
    padding: Padding,
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum Padding {
    Omit,
    Include,
}

impl<'a> Encoder<'a> {
    /// Encodes one complete three-byte Base64 quantum.
    pub const fn quantum(bytes: [u8; 3]) -> [u8; 4] {
        let value = ((bytes[0] as u32) << 16) | ((bytes[1] as u32) << 8) | bytes[2] as u32;
        [
            base64::TABLE[((value >> 18) & 63) as usize],
            base64::TABLE[((value >> 12) & 63) as usize],
            base64::TABLE[((value >> 6) & 63) as usize],
            base64::TABLE[(value & 63) as usize],
        ]
    }

    pub const fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            padding: Padding::Omit,
        }
    }

    pub const fn padded(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            padding: Padding::Include,
        }
    }
}

impl encoded::Encoded for Encoder<'_> {}

impl field::Encode for Encoder<'_> {
    fn encoded_len(&self) -> usize {
        let blocks = self.bytes.len() / 3;
        let rest = self.bytes.len() % 3;
        let tail = if rest == 0 {
            0
        } else {
            match self.padding {
                Padding::Omit => rest + 1,
                Padding::Include => 4,
            }
        };
        blocks * 4 + tail
    }

    fn try_write<W: Sink>(self, out: &mut W) -> Result<(), W::Error> {
        let (chunks, rest) = self.bytes.as_chunks::<3>();
        for &chunk in chunks {
            out.write_slice(&Self::quantum(chunk))?;
        }
        let Some(&first) = rest.first() else {
            return Ok(());
        };
        let Some(&second) = rest.get(1) else {
            let [a, b, _, _] = Self::quantum([first, 0, 0]);
            let bytes = [a, b, b'=', b'='];
            let len = match self.padding {
                Padding::Omit => 2,
                Padding::Include => 4,
            };
            return out.write_slice(&bytes[..len]);
        };
        let [a, b, c, _] = Self::quantum([first, second, 0]);
        let bytes = [a, b, c, b'='];
        let len = match self.padding {
            Padding::Omit => 3,
            Padding::Include => 4,
        };
        out.write_slice(&bytes[..len])
    }
}

const _: () = {
    assert!(isize::MAX as usize / 3 <= (usize::MAX - 4) / 4);
    assert!(core::mem::size_of::<Padding>() == core::mem::size_of::<bool>());
    assert!(core::mem::size_of::<Encoder<'_>>() == 3 * core::mem::size_of::<usize>());
};
