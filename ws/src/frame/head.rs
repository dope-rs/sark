use std::{num, ops};

use crate::frame::Error;

pub(crate) trait Wire: ops::Deref<Target = [u8]> + Sized {
    fn chunk<const N: usize>(self) -> Option<([u8; N], Self)>;
    fn cut(self, len: usize) -> Option<(Self, Self)>;
}

impl Wire for &[u8] {
    fn chunk<const N: usize>(self) -> Option<([u8; N], Self)> {
        let (bytes, tail) = self.split_first_chunk()?;
        Some((*bytes, tail))
    }

    fn cut(self, len: usize) -> Option<(Self, Self)> {
        self.split_at_checked(len)
    }
}

impl Wire for &mut [u8] {
    fn chunk<const N: usize>(self) -> Option<([u8; N], Self)> {
        let (bytes, tail) = self.split_first_chunk_mut()?;
        Some((*bytes, tail))
    }

    fn cut(self, len: usize) -> Option<(Self, Self)> {
        self.split_at_mut_checked(len)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Head {
    pub fin: bool,
    pub opcode: u8,
    pub mask: Option<[u8; 4]>,
    start: num::NonZero<usize>,
    payload_end: num::NonZero<usize>,
}

impl Head {
    pub fn parse(buf: &[u8], start: usize, max: usize) -> Result<Option<Head>, Error> {
        let Some((head, _)) = Self::read(buf, start, max)? else {
            return Ok(None);
        };
        Ok(Some(head))
    }

    pub(crate) fn read<S: Wire>(
        buf: S,
        start: usize,
        max: usize,
    ) -> Result<Option<(Head, S)>, Error> {
        let base = num::NonZero::<usize>::MIN
            .saturating_add(1)
            .checked_add(start)
            .ok_or(Error::Offset { start, amount: 2 })?;
        let Some((_, bytes)) = buf.cut(start) else {
            return Ok(None);
        };
        let Some(([b0, b1], rest)) = bytes.chunk::<2>() else {
            return Ok(None);
        };
        let room = rest.len();
        if (b0 & 0x70) != 0 {
            return Err(Error::Reserved { bits: b0 & 0x70 });
        }
        let fin = (b0 & 0x80) != 0;
        let opcode = b0 & 0x0f;
        let masked = (b1 & 0x80) != 0;

        let marker = b1 & 0x7f;
        let (len, tail) = match marker {
            126 => {
                let Some((bytes, tail)) = rest.chunk() else {
                    return Ok(None);
                };
                let len = usize::from(u16::from_be_bytes(bytes));
                if len < 126 {
                    return Err(Error::NonCanonical {
                        marker,
                        length: len as u64,
                    });
                }
                (len, tail)
            }
            127 => {
                let Some((bytes, tail)) = rest.chunk() else {
                    return Ok(None);
                };
                let raw = u64::from_be_bytes(bytes);
                if raw & 0x8000_0000_0000_0000 != 0 {
                    return Err(Error::Length { value: raw });
                }
                if raw <= u64::from(u16::MAX) {
                    return Err(Error::NonCanonical {
                        marker,
                        length: raw,
                    });
                }
                let Ok(len) = usize::try_from(raw) else {
                    return Err(Error::Length { value: raw });
                };
                (len, tail)
            }
            short => (usize::from(short), rest),
        };

        if len > max {
            return Err(Error::Payload {
                actual: len,
                maximum: max,
            });
        }

        let (mask, payload) = if masked {
            let Some((key, payload)) = tail.chunk() else {
                return Ok(None);
            };
            (Some(key), payload)
        } else {
            (None, tail)
        };

        let offset = base.saturating_add(room - payload.len());
        let end = offset.checked_add(len).ok_or(Error::Offset {
            start: offset.get(),
            amount: len,
        })?;
        let head = Head {
            fin,
            opcode,
            mask,
            start: offset,
            payload_end: end,
        };
        Ok(Some((head, payload)))
    }

    pub const fn start(&self) -> num::NonZero<usize> {
        self.start
    }

    pub const fn payload_end(&self) -> num::NonZero<usize> {
        self.payload_end
    }

    pub fn payload_len(&self) -> usize {
        self.payload_end.get() - self.start.get()
    }
}

const _: () = {
    assert!(size_of::<Head>() == 3 * size_of::<usize>());
    assert!(size_of::<Option<Head>>() == size_of::<Head>());
};
