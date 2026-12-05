use std::num;

use o3::buffer::{
    storage,
    write::{self, Init as _, consume},
};

mod raw;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Reserved { bits: u8 },
    NonCanonical { marker: u8, length: u64 },
    Payload { actual: usize, maximum: usize },
    Length { value: u64 },
    Offset { start: usize, amount: usize },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanError {
    Opcode { actual: u8 },
    Control { fin: bool, length: usize },
    Length { payload: usize, masked: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindError {
    Payload { expected: usize, actual: usize },
    Mask { expected: bool, actual: bool },
    Capacity { required: usize, available: usize },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Head {
    pub fin: bool,
    pub opcode: u8,
    pub mask: Option<[u8; 4]>,
    start: num::NonZero<usize>,
    payload_end: num::NonZero<usize>,
}

pub const MAX_CONTROL_PAYLOAD: usize = 125;
pub const MAX_SERVER_CONTROL_WIRE: usize = 2 + MAX_CONTROL_PAYLOAD;

/// Exact immutable wire plan shared by direct server writes and owned client
/// frames. Opcode, control shape, and length admission happen once; encoding
/// retains those proofs and never grows a buffer.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Plan {
    header: Header,
    masked: bool,
    wire_len: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Header {
    first: u8,
    width: u8,
}

impl Header {
    fn try_new(opcode: u8, fin: bool, len: usize) -> Result<Self, PlanError> {
        match opcode {
            0x0..=0x2 => {}
            0x8..=0xa => {
                if !fin || len > MAX_CONTROL_PAYLOAD {
                    return Err(PlanError::Control { fin, length: len });
                }
            }
            _ => return Err(PlanError::Opcode { actual: opcode }),
        }
        Ok(Self::new(opcode, fin, Self::width(len)))
    }

    fn new(opcode: u8, fin: bool, width: u8) -> Self {
        Self {
            first: (u8::from(fin) << 7) | opcode,
            width,
        }
    }

    const fn len(self, masked: bool) -> usize {
        self.width as usize + 4 * masked as usize
    }

    fn width(len: usize) -> u8 {
        if len <= 125 {
            2
        } else if len <= usize::from(u16::MAX) {
            4
        } else {
            10
        }
    }
}

const _: () = assert!(size_of::<Plan>() == 2 * size_of::<usize>());

#[derive(Clone, Copy)]
pub struct Frame<'a> {
    header: Header,
    payload: &'a [u8],
    mask: Option<[u8; 4]>,
}

/// A masked frame sequence retaining its admitted payload and header widths.
#[derive(Clone, Copy)]
pub(crate) struct Frames<'a> {
    data: &'a [u8],
    chunk: num::NonZero<usize>,
    opcode: u8,
    head: u8,
    last: u8,
    done: bool,
}

pub(crate) struct Masked<'a> {
    header: Header,
    payload: &'a [u8],
}

impl<'a> Frames<'a> {
    pub(crate) fn new(
        opcode: u8,
        data: &'a [u8],
        chunk: num::NonZero<usize>,
    ) -> Result<Self, PlanError> {
        let full = data.len().min(chunk.get());
        let last = if data.len() <= chunk.get() {
            full
        } else {
            (data.len() - 1) % chunk.get() + 1
        };
        let head = Header::try_new(opcode, data.len() <= chunk.get(), full)?.width;
        let last = if last == full {
            head
        } else {
            Header::width(last)
        };
        Ok(Self {
            data,
            chunk,
            opcode,
            head,
            last,
            done: false,
        })
    }

    pub(crate) fn lengths(&self) -> (num::NonZero<usize>, usize, usize) {
        let full = self.data.len().min(self.chunk.get());
        let wire = full + usize::from(self.head) + 4;
        if self.data.len() <= self.chunk.get() {
            return (num::NonZero::<usize>::MIN, wire, wire);
        }
        let count =
            num::NonZero::<usize>::MIN.saturating_add((self.data.len() - 1) / self.chunk.get());
        let last = (self.data.len() - 1) % self.chunk.get() + 1;
        (count, wire, last + usize::from(self.last) + 4)
    }

    pub(crate) const fn opcode(&self) -> u8 {
        self.opcode
    }
}

impl<'a> Iterator for Frames<'a> {
    type Item = Masked<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let (payload, tail) = self.data.split_at(self.data.len().min(self.chunk.get()));
        let fin = tail.is_empty();
        let head = if fin { self.last } else { self.head };
        let header = Header::new(self.opcode, fin, head);
        self.data = tail;
        self.opcode = 0;
        self.done = fin;
        Some(Masked { header, payload })
    }
}

impl<'a> Masked<'a> {
    pub(crate) fn bind(self, mask: [u8; 4]) -> Frame<'a> {
        Frame {
            header: self.header,
            payload: self.payload,
            mask: Some(mask),
        }
    }
}

const _: () = assert!(size_of::<Frames<'_>>() == 4 * size_of::<usize>());

impl Plan {
    pub fn new(opcode: u8, fin: bool, len: usize, masked: bool) -> Result<Self, PlanError> {
        let header = Header::try_new(opcode, fin, len)?;
        let wire_len = header
            .len(masked)
            .checked_add(len)
            .ok_or(PlanError::Length {
                payload: len,
                masked,
            })?;
        Ok(Self {
            header,
            masked,
            wire_len,
        })
    }

    pub const fn wire_len(self) -> usize {
        self.wire_len
    }

    pub(crate) fn capacity(payload: num::NonZero<u32>) -> num::NonZero<usize> {
        let payload = num::NonZero::<usize>::MIN.saturating_add(payload.get() as usize - 1);
        payload.saturating_add(usize::from(Header::width(payload.get())))
    }

    pub fn bind<'a>(self, data: &'a [u8], mask: Option<[u8; 4]>) -> Result<Frame<'a>, BindError> {
        let expected = self.wire_len - self.header.len(self.masked);
        if data.len() != expected {
            return Err(BindError::Payload {
                expected,
                actual: data.len(),
            });
        }
        if mask.is_some() != self.masked {
            return Err(BindError::Mask {
                expected: self.masked,
                actual: mask.is_some(),
            });
        }
        Ok(Frame {
            header: self.header,
            payload: data,
            mask,
        })
    }
}

impl<'p> Frame<'p> {
    /// Server responses supply fixed text/binary opcodes, a two-byte close, or
    /// an admitted inbound control request. Those callers retain the opcode
    /// and control-payload proofs; every response is final and unmasked.
    pub(crate) fn server(opcode: u8, payload: &'p [u8]) -> Self {
        Self {
            header: Header::new(opcode, true, Header::width(payload.len())),
            payload,
            mask: None,
        }
    }

    pub(crate) const fn wire_len(self) -> usize {
        self.payload.len() + self.header.len(self.mask.is_some())
    }

    pub fn encode(self, dst: &mut [u8]) -> Result<usize, BindError> {
        let mut output = write::raw::Slice::new(dst);
        output.try_init(&self).map_err(|error| {
            let (required, room) = error.into_parts();
            BindError::Capacity {
                required: required.get(),
                available: room,
            }
        })?;
        Ok(output.len())
    }

    /// Builds one exact-capacity shared owner. A masked payload is read and
    /// written once; freezing transfers the same allocation into egress.
    pub fn try_owned(self) -> Result<storage::Shared, storage::BuildError<consume::Error>> {
        let mut owned = storage::Owned::try_with(self.wire_len())?;
        owned.try_init(&self).map_err(storage::BuildError::Build)?;
        Ok(owned.freeze())
    }
}

impl Head {
    pub fn parse(buf: &[u8], start: usize, max: usize) -> Result<Option<Head>, Error> {
        let base = num::NonZero::<usize>::MIN
            .saturating_add(1)
            .checked_add(start)
            .ok_or(Error::Offset { start, amount: 2 })?;
        let Some((&[b0, b1], rest)) = buf.get(start..).and_then(<[u8]>::split_first_chunk::<2>)
        else {
            return Ok(None);
        };
        if (b0 & 0x70) != 0 {
            return Err(Error::Reserved { bits: b0 & 0x70 });
        }
        let fin = (b0 & 0x80) != 0;
        let opcode = b0 & 0x0f;
        let masked = (b1 & 0x80) != 0;

        let marker = b1 & 0x7f;
        let (len, tail) = match marker {
            126 => {
                let Some((&bytes, tail)) = rest.split_first_chunk() else {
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
                let Some((&bytes, tail)) = rest.split_first_chunk() else {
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
            let Some((&key, payload)) = tail.split_first_chunk() else {
                return Ok(None);
            };
            (Some(key), payload)
        } else {
            (None, tail)
        };

        let offset = base.saturating_add(rest.len() - payload.len());
        let end = offset.checked_add(len).ok_or(Error::Offset {
            start: offset.get(),
            amount: len,
        })?;
        Ok(Some(Head {
            fin,
            opcode,
            mask,
            start: offset,
            payload_end: end,
        }))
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
