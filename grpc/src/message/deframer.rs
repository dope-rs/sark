use std::mem;

use o3::buffer::{segments::{source, Source}, storage::inline};

use crate::message::{Compression, DataChunk, Error, Frame, HEADER_LEN, Wire};

/// A complete header whose compression and length passed admission once.
#[derive(Clone, Copy)]
struct Header {
    len: u32,
    compression: Compression,
}

#[derive(Clone, Copy)]
enum Failure {
    Compression(u8),
    Length(u32),
}

impl Failure {
    fn error(self, max: usize) -> Error {
        match self {
            Self::Compression(flag) => Error::BadCompressionFlag(flag),
            Self::Length(len) => Error::MessageTooLarge {
                len: len as usize,
                max,
            },
        }
    }
}

impl Header {
    fn try_new(bytes: &[u8; HEADER_LEN], max: usize) -> Result<Self, Failure> {
        let [flag, length @ ..] = bytes;
        let mode = match flag {
            0 => Compression::Plain,
            1 => Compression::Compressed,
            other => return Err(Failure::Compression(*other)),
        };
        let len = u32::from_be_bytes(*length);
        if len as usize > max {
            return Err(Failure::Length(len));
        }
        Ok(Self {
            len,
            compression: mode,
        })
    }
}

enum State<'d> {
    Header(inline::Bytes<HEADER_LEN>),
    Body { header: Header, payload: Source<'d> },
    Failed(Failure),
}

pub struct Deframer<'d> {
    max_message_len: usize,
    state: State<'d>,
}

impl<'d> Deframer<'d> {
    pub fn new(max: usize) -> Self {
        Self {
            max_message_len: max,
            state: State::Header(inline::Bytes::new()),
        }
    }

    pub fn is_idle(&self) -> bool {
        matches!(&self.state, State::Header(header) if header.is_empty())
    }

    pub(crate) fn payload(&self) -> Option<&Source<'d>> {
        match &self.state {
            State::Body { payload, .. } => Some(payload),
            State::Header(_) | State::Failed(_) => None,
        }
    }

    pub fn next<P>(
        &mut self,
        input: &mut DataChunk<'d, P>,
        pool: &source::Pool<'d>,
    ) -> Result<Option<Frame<'d, Wire>>, Error> {
        loop {
            match &mut self.state {
                State::Header(bytes) => {
                    if input.is_empty() {
                        return Ok(None);
                    }
                    let mut output = bytes.fit(input.len());
                    input.try_copy(output.as_mut()).map_err(Error::Input)?;
                    output.commit();
                    let Some(bytes) = bytes.as_ref().first_chunk::<HEADER_LEN>() else {
                        return Ok(None);
                    };
                    let header = match Header::try_new(bytes, self.max_message_len) {
                        Ok(header) => header,
                        Err(failure) => {
                            self.state = State::Failed(failure);
                            return Err(failure.error(self.max_message_len));
                        }
                    };
                    self.state = State::Body { header, payload: Source::EMPTY };
                }
                State::Body { header, payload } => {
                    let remaining = header.len as usize - payload.len();
                    let amount = remaining.min(input.len());
                    if amount != 0 {
                        input.try_move(amount, payload, pool).map_err(Error::Transfer)?;
                    }
                    if amount != remaining {
                        return Ok(None);
                    }
                    let compression = header.compression;
                    let payload = mem::replace(payload, Source::EMPTY);
                    self.state = State::Header(inline::Bytes::new());
                    return Ok(Some(Frame { payload, state: Wire { compression } }));
                }
                State::Failed(failure) => return Err(failure.error(self.max_message_len)),
            }
        }
    }
}

const _: () = assert!(
    size_of::<Deframer<'static>>()
        <= size_of::<(usize, Source<'static>, usize, Compression)>()
);
