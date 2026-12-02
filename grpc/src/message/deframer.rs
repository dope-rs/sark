use o3::buffer::storage::Shared;
use std::mem;

use o3::buffer::{
    resident,
    segments,
    storage::{NonEmpty, inline},
};
use sark_h2::conn::event;

use crate::message::{Compression, Error, Frame, HEADER_LEN, Wire};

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
    Body { len: u32, frame: Frame<'d, Wire> },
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

    pub(crate) fn usage(&self) -> segments::Plan {
        match &self.state {
            State::Body { frame, .. } => frame.usage(),
            State::Header(_) | State::Failed(_) => segments::Plan {
                segments: 0,
                chains: 0,
            },
        }
    }

    pub(crate) fn next(
        &mut self,
        input: &mut event::DataPayload<'d>,
        pool: &segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>,
    ) -> Result<Option<Frame<'d, Wire>>, Error> {
        loop {
            match &mut self.state {
                State::Header(bytes) => {
                    if input.is_empty() {
                        return Ok(None);
                    }
                    input.copy_prefix(bytes);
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
                    self.state = State::Body {
                        len: header.len,
                        frame: Frame::empty(Wire {
                            compression: header.compression,
                        }),
                    };
                }
                State::Body { len, frame } => {
                    let remaining = *len as usize - frame.len();
                    let amount = if remaining == 0 {
                        0
                    } else {
                        frame
                            .append(input, pool, remaining)
                            .map_err(Error::Transfer)?
                    };
                    if amount != remaining {
                        return Ok(None);
                    }
                    let state = frame.state;
                    let frame = mem::replace(frame, Frame::empty(state));
                    self.state = State::Header(inline::Bytes::new());
                    return Ok(Some(frame));
                }
                State::Failed(failure) => return Err(failure.error(self.max_message_len)),
            }
        }
    }
}
