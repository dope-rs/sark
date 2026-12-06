use core::{mem, ops};

use crate::field::text::percent::{octet, scan::Scan};

mod sealed;

#[derive(Debug)]
pub enum Error {
    Bounds {
        capacity: usize,
        source: ops::Range<usize>,
        destination: usize,
    },
}

pub struct Decoder<'a> {
    bytes: &'a mut [u8],
    read: usize,
    start: usize,
    written: usize,
}

impl<'a> Decoder<'a> {
    pub fn new(bytes: &'a mut [u8], src: ops::Range<usize>, dst: usize) -> Result<Self, Error> {
        let capacity = bytes.len();
        if let Some(read) = src.start.checked_sub(dst)
            && src.start <= src.end
            && let Some(bytes) = bytes.get_mut(dst..src.end)
        {
            Ok(Self {
                bytes,
                read,
                start: dst,
                written: 0,
            })
        } else {
            Err(Error::Bounds {
                capacity,
                source: src,
                destination: dst,
            })
        }
    }

    /// Decodes within the admitted window without expanding the input.
    /// Each token consumes at least as many bytes as UTF-8 repair emits.
    pub fn decode(mut self) -> Written {
        let mut next = None;
        loop {
            let byte = match next {
                Some(byte) => byte,
                None => {
                    let literal = Scan::new(sealed::rest(&self)).literal();
                    if literal != 0 {
                        sealed::copy(&mut self, literal);
                    }
                    let Some(byte) = self.token() else { break };
                    byte
                }
            };
            next = self.scalar(byte);
        }
        Written::new(self.start..self.start + self.written)
    }

    fn token(&mut self) -> Option<u8> {
        let (&byte, tail) = sealed::rest(self).split_first()?;
        if byte == b'%'
            && let [high, low, ..] = tail
            && let Some(decoded) = octet::decode(*high, *low)
        {
            self.read += 3;
            Some(decoded)
        } else {
            self.read += 1;
            Some(byte)
        }
    }

    fn scalar(&mut self, first: u8) -> Option<u8> {
        let width = match first {
            0x00..=0x7f => {
                sealed::write(self, &[first]);
                return None;
            }
            0xc2..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf4 => 4,
            _ => {
                sealed::write(self, b"?");
                return None;
            }
        };
        let mut bytes = [first, 0, 0, 0];
        for (index, slot) in bytes[1..width].iter_mut().enumerate() {
            match self.token() {
                Some(byte @ 0x80..=0xbf) => *slot = byte,
                next => {
                    sealed::write(self, &b"????"[..1 + index]);
                    return next;
                }
            }
        }
        let out = match (first, bytes[1]) {
            (0xe0, 0x80..=0x9f)
            | (0xed, 0xa0..=0xbf)
            | (0xf0, 0x80..=0x8f)
            | (0xf4, 0x90..=0xbf) => b"????",
            _ => &bytes,
        };
        sealed::write(self, &out[..width]);
        None
    }
}

const _: () = assert!(
    mem::size_of::<Decoder<'_>>() == mem::size_of::<&mut [u8]>() + 3 * mem::size_of::<usize>()
);

/// An exact range of UTF-8 emitted by the repairing decoder.
/// Only admitted decoding constructs this proof; the owner must preserve its bytes.
pub struct Written {
    range: ops::Range<usize>,
}

impl Written {
    const fn new(range: ops::Range<usize>) -> Self {
        Self { range }
    }

    pub fn range(self) -> ops::Range<usize> {
        self.range
    }
}

const _: () = assert!(size_of::<Written>() == 2 * size_of::<usize>());
