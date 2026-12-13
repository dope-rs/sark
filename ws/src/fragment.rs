use std::{mem, str};

use o3::{
    alloc,
    buffer::{
        storage::text::{Join, JoinError},
        write::Suffix,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    UnexpectedNonContinuation,
    UnexpectedContinuation,
    PayloadTooLarge,
}

pub(crate) enum PrepareError {
    Text(Utf8),
    Allocation(alloc::Error),
}

impl From<JoinError> for PrepareError {
    fn from(error: JoinError) -> Self {
        match error {
            JoinError::Text { valid, error } => Self::Text(Utf8 { valid, error }),
            JoinError::Allocation(error) => Self::Allocation(error),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Utf8 {
    pub valid: usize,
    pub error: Option<usize>,
}

impl From<str::Utf8Error> for Utf8 {
    fn from(error: str::Utf8Error) -> Self {
        Self {
            valid: error.valid_up_to(),
            error: error.error_len(),
        }
    }
}

/// One message committed by the frame whose admission already bounded it.
pub enum Message<'a> {
    WholeText(&'a str),
    WholeBinary(&'a [u8]),
    JoinedText(String),
    JoinedBinary(Vec<u8>),
}

pub(crate) struct Buffer {
    opcode: Option<Kind>,
    payload: Vec<u8>,
    max_payload: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Text,
    Binary,
}

/// The exact transition one admitted header performs, resolved once: a
/// completing frame's message length is fixed in the same step, so every later
/// layer reads the decision instead of re-deriving it from the same proof.
#[derive(Clone, Copy)]
pub(crate) enum Admission {
    Whole(Kind, usize),
    Joined(Kind, usize),
    /// This frame leaves a partially assembled message awaiting more input.
    Fragment(Partial),
}

/// A frame that extends the partially assembled message it continues.
#[derive(Clone, Copy)]
pub(crate) enum Partial {
    Begin(Kind),
    Continue,
}

const _: () = assert!(mem::size_of::<Buffer>() == 5 * mem::size_of::<usize>());

impl Buffer {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            opcode: None,
            payload: Vec::new(),
            max_payload: max,
        }
    }

    pub(crate) fn admit(&self, opcode: u8, fin: bool, len: usize) -> Result<Admission, Error> {
        match opcode {
            0x1 => self.start(Kind::Text, fin, len),
            0x2 => self.start(Kind::Binary, fin, len),
            0x0 => {
                let opcode = self.opcode.ok_or(Error::UnexpectedContinuation)?;
                let Some(total) = self.payload.len().checked_add(len) else {
                    return Err(Error::PayloadTooLarge);
                };
                if total > self.max_payload {
                    return Err(Error::PayloadTooLarge);
                }
                Ok(if fin {
                    Admission::Joined(opcode, total)
                } else {
                    Admission::Fragment(Partial::Continue)
                })
            }
            _ => Err(Error::UnexpectedNonContinuation),
        }
    }

    fn start(&self, opcode: Kind, fin: bool, len: usize) -> Result<Admission, Error> {
        if self.opcode.is_some() {
            return Err(Error::UnexpectedNonContinuation);
        }
        if len > self.max_payload {
            return Err(Error::PayloadTooLarge);
        }
        Ok(if fin {
            Admission::Whole(opcode, len)
        } else {
            Admission::Fragment(Partial::Begin(opcode))
        })
    }

    /// Validates and reserves without publishing bytes or fragment progress.
    pub(crate) fn prepare<'state, 'payload>(
        &'state mut self,
        proof: Admission,
        data: &'payload [u8],
    ) -> Result<Prepared<'state, 'payload>, PrepareError> {
        let (kind, len) = match proof {
            Admission::Whole(Kind::Text, len) => {
                let text = str::from_utf8(data)
                    .map_err(Utf8::from)
                    .map_err(PrepareError::Text)?;
                (ReadyKind::WholeText(text), len)
            }
            Admission::Whole(Kind::Binary, len) => (ReadyKind::WholeBinary(data), len),
            Admission::Joined(Kind::Text, len) => {
                let join = Join::try_new(&mut self.payload, data)?;
                (ReadyKind::JoinedText(&mut self.opcode, join), len)
            }
            Admission::Joined(Kind::Binary, len) => {
                let suffix = Suffix::try_reserve(&mut self.payload, data)
                    .map_err(PrepareError::Allocation)?;
                (ReadyKind::JoinedBinary(&mut self.opcode, suffix), len)
            }
            Admission::Fragment(partial) => {
                let suffix = Suffix::try_reserve(&mut self.payload, data)
                    .map_err(PrepareError::Allocation)?;
                return Ok(Prepared::Fragment(Pending {
                    opcode: &mut self.opcode,
                    suffix,
                    partial,
                }));
            }
        };
        Ok(Prepared::Message(Ready { kind, len }))
    }
}

pub(crate) enum Prepared<'state, 'payload> {
    Message(Ready<'state, 'payload>),
    Fragment(Pending<'state, 'payload>),
}

/// A validated completion retains the source and any fragment owner until commit.
pub(crate) struct Ready<'state, 'payload> {
    kind: ReadyKind<'state, 'payload>,
    len: usize,
}

enum ReadyKind<'state, 'payload> {
    WholeText(&'payload str),
    WholeBinary(&'payload [u8]),
    JoinedText(&'state mut Option<Kind>, Join<'state, 'payload>),
    JoinedBinary(&'state mut Option<Kind>, Suffix<'state, 'payload>),
}

impl<'payload> Ready<'_, 'payload> {
    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn commit(self) -> Message<'payload> {
        match self.kind {
            ReadyKind::WholeText(text) => Message::WholeText(text),
            ReadyKind::WholeBinary(data) => Message::WholeBinary(data),
            ReadyKind::JoinedText(opcode, join) => {
                *opcode = None;
                Message::JoinedText(join.commit())
            }
            ReadyKind::JoinedBinary(opcode, suffix) => {
                *opcode = None;
                Message::JoinedBinary(mem::take(suffix.commit()))
            }
        }
    }
}

pub(crate) struct Pending<'state, 'payload> {
    opcode: &'state mut Option<Kind>,
    suffix: Suffix<'state, 'payload>,
    partial: Partial,
}

impl Pending<'_, '_> {
    pub(crate) fn commit(self) {
        self.suffix.commit();
        if let Partial::Begin(kind) = self.partial {
            *self.opcode = Some(kind);
        }
    }
}
