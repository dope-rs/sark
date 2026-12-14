use o3::buffer::{
    self, storage,
    write::{self, Pair, consume},
};
use std::{borrow::BorrowMut, num};

use crate::mask::Key;

mod head;

pub use head::Head;
pub(crate) use head::Wire;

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

impl From<consume::Error> for BindError {
    fn from(error: consume::Error) -> Self {
        let (required, room) = error.into_parts();
        Self::Capacity {
            required: required.get(),
            available: room,
        }
    }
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

    fn try_write<N: buffer::raw::Length>(
        self,
        out: &mut write::raw::Slice<'_, impl BorrowMut<N>, N>,
        payload: &[u8],
    ) -> Result<(), consume::Error> {
        self.pair(out, payload, &[])?.copy();
        Ok(())
    }

    fn pair<'a, 'p, N: buffer::raw::Length, const K: usize>(
        self,
        out: &'a mut write::raw::Slice<'_, impl BorrowMut<N>, N>,
        payload: &'p [u8],
        key: &[u8; K],
    ) -> Result<Pair<'p, &'a mut N>, consume::Error> {
        let len = payload.len();
        let first = self.first;
        let bit = u8::from(K != 0) << 7;
        match self.width {
            2 => Pair::try_new(out, &[first, bit | len as u8], &[], key, payload),
            4 => Pair::try_new(
                out,
                &[first, bit | 126],
                &(len as u16).to_be_bytes(),
                key,
                payload,
            ),
            _ => Pair::try_new(
                out,
                &[first, bit | 127],
                &(len as u64).to_be_bytes(),
                key,
                payload,
            ),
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
    pub(crate) fn plan(
        opcode: u8,
        data: &'a [u8],
        chunk: num::NonZero<usize>,
    ) -> Result<(Self, num::NonZero<usize>, usize, usize), PlanError> {
        let full = data.len().min(chunk.get());
        let single = full == data.len();
        let head = Header::try_new(opcode, single, full)?.width;
        let wire = full + usize::from(head) + 4;
        let mut frames = Self {
            data,
            chunk,
            opcode,
            head,
            last: head,
            done: false,
        };
        if single {
            return Ok((frames, num::NonZero::<usize>::MIN, wire, wire));
        }
        let end = data.len() - 1;
        let count = num::NonZero::<usize>::MIN.saturating_add(end / chunk);
        let last = end % chunk + 1;
        if last != full {
            frames.last = Header::width(last);
        }
        let tail = last + usize::from(frames.last) + 4;
        Ok((frames, count, wire, tail))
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

    const fn payload_len(self) -> usize {
        self.wire_len() - self.header.len(self.masked)
    }

    pub(crate) fn try_send(
        self,
        mut output: write::raw::Slice<'_, &mut usize>,
        opcode: u8,
        data: &[u8],
    ) -> Result<(), consume::Error> {
        let width = if data.len() == self.payload_len() {
            self.header.width
        } else {
            Header::width(data.len())
        };
        Header::new(opcode, true, width).try_write(&mut output, data)
    }

    pub(crate) fn capacity(payload: num::NonZero<u32>) -> num::NonZero<usize> {
        let payload = num::NonZero::<usize>::MIN.saturating_add(payload.get() as usize - 1);
        payload.saturating_add(usize::from(Header::width(payload.get())))
    }

    pub fn bind<'a>(self, data: &'a [u8], mask: Option<[u8; 4]>) -> Result<Frame<'a>, BindError> {
        let expected = self.payload_len();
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

impl From<Plan> for usize {
    fn from(value: Plan) -> Self {
        value.wire_len()
    }
}

impl<'p> Frame<'p> {
    /// Server responses supply fixed text/binary opcodes, a two-byte close, or
    /// an admitted inbound control request. Those callers retain the opcode
    /// and control-payload proofs; every response is final and unmasked.
    pub(crate) fn try_server(
        opcode: u8,
        payload: &'p [u8],
        output: &mut write::raw::Slice<'_, &mut usize>,
    ) -> Result<(), consume::Error> {
        Header::new(opcode, true, Header::width(payload.len())).try_write(output, payload)
    }

    const fn wire_len(&self) -> usize {
        self.payload.len() + self.header.len(self.mask.is_some())
    }

    pub fn encode(self, dst: &mut [u8]) -> Result<usize, BindError> {
        let mut output = write::raw::Slice::new(dst);
        self.try_write(&mut output)?;
        Ok(output.len())
    }

    fn try_write<N: buffer::raw::Length>(
        self,
        output: &mut write::raw::Slice<'_, impl BorrowMut<N>, N>,
    ) -> Result<(), consume::Error> {
        let Some(key) = self.mask else {
            return self.header.try_write(output, self.payload);
        };
        let mut pair = self.header.pair(output, self.payload, &key)?;
        Key::new(key).copy(pair.parts());
        pair.commit();
        Ok(())
    }

    /// Builds one exact-capacity shared owner. A masked payload is read and
    /// written once; freezing transfers the same allocation into egress.
    pub fn try_owned(self) -> Result<storage::Shared, storage::AllocError> {
        let mut owner = storage::Owned::try_with(self.wire_len())?;
        self.try_write(&mut write::raw::Slice::from(&mut owner))
            .map_err(storage::AllocError::Capacity)?;
        Ok(owner.freeze())
    }
}
