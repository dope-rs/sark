//! HPACK and QPACK string literal decoding.

use o3::{buffer::write, depot::map::ledger};

use crate::http::{
    field::metadata::hpack::huffman::decoder::{self, DecodeError, Progress},
    payload::compress::dynamic::insert::{self, write::Phase},
};

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    Plain,
    Huffman,
}

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Completion {
    Pending,
    Complete,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Plain,
    Huffman(decoder::Decoder),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Cursor<L = u32> {
    remaining: usize,
    decoded_len: L,
    state: State,
}

impl<L> Cursor<L> {
    const fn start(len: usize, encoding: Encoding, count: L) -> Self {
        Self {
            remaining: len,
            decoded_len: count,
            state: match encoding {
                Encoding::Plain => State::Plain,
                Encoding::Huffman => State::Huffman(decoder::Decoder::new()),
            },
        }
    }

    pub const fn remaining(&self) -> usize {
        self.remaining
    }

    fn split<'a>(&self, input: &'a [u8]) -> (&'a [u8], &'a [u8]) {
        input.split_at(input.len().min(self.remaining))
    }

    fn decode<W: write::Sink>(
        &self,
        payload: &[u8],
        sink: &mut W,
    ) -> super::Decoded<State, W::Error> {
        match self.state {
            State::Huffman(decoder) => {
                let (next, decoded) = decoder.write(payload, sink)?;
                Ok((State::Huffman(next), decoded))
            }
            State::Plain => match sink.write_slice(payload) {
                Ok(()) => Ok((State::Plain, payload.len())),
                Err(cause) => Err((DecodeError::Sink(cause), Progress::new(0, 0))),
            },
        }
    }

    fn consume(&mut self, consumed: usize, state: State) {
        self.remaining -= consumed;
        self.state = state;
    }

    pub fn validate(self) -> Result<(), decoder::Error> {
        if self.remaining != 0 {
            return Err(decoder::Error);
        }
        if let State::Huffman(decoder) = self.state {
            decoder.finish()?;
        }
        Ok(())
    }
}

impl Cursor<()> {
    pub const fn staged(len: usize, encoding: Encoding) -> Self {
        Self::start(len, encoding, ())
    }

    pub fn insert(
        &mut self,
        input: &mut &[u8],
        mut writer: insert::Writer<'_, impl Phase>,
    ) -> Result<(), DecodeError<ledger::WriteError>> {
        let (payload, tail) = self.split(input);
        let (state, _) = self
            .decode(payload, &mut writer)
            .map_err(|(cause, _offset)| cause)?;
        self.consume(payload.len(), state);
        *input = tail;
        Ok(())
    }
}

impl Cursor {
    pub const fn new(len: usize, encoding: Encoding) -> Self {
        Self::start(len, encoding, 0)
    }

    pub const fn decoded_len(&self) -> usize {
        self.decoded_len as usize
    }

    pub const fn completion(&self) -> Completion {
        if self.remaining == 0 {
            Completion::Complete
        } else {
            Completion::Pending
        }
    }

    pub fn output_bound(&self, input: usize) -> Result<usize, decoder::Error> {
        let consumed = input.min(self.remaining);
        match self.state {
            State::Huffman(_) => consumed.checked_mul(2).ok_or(decoder::Error),
            State::Plain => Ok(consumed),
        }
    }

    pub fn feed_count(&mut self, input: &[u8]) -> Result<(), decoder::Error> {
        let (payload, _) = self.split(input);
        let (state, decoded) = match self.state {
            State::Huffman(decoder) => {
                let (next, decoded) = decoder.feed_count(payload)?;
                (State::Huffman(next), decoded)
            }
            State::Plain => (State::Plain, payload.len()),
        };
        self.advance(payload.len(), decoded, state)
    }

    pub fn feed_into<W: write::Sink>(
        &mut self,
        input: &[u8],
        mut sink: W,
    ) -> Result<(usize, W), decoder::Failure<W, W::Error>> {
        let (payload, _) = self.split(input);
        let consumed = payload.len();
        let (cause, progress) = match self.decode(payload, &mut sink) {
            Err(failure) => failure,
            Ok((state, decoded)) => match self.advance(consumed, decoded, state) {
                Ok(()) => return Ok((consumed, sink)),
                Err(cause) => (
                    DecodeError::InvalidEncoding(cause),
                    Progress::new(consumed, decoded),
                ),
            },
        };
        Err(decoder::Failure {
            sink,
            cause,
            progress,
        })
    }

    pub fn finish(self) -> Result<usize, decoder::Error> {
        self.validate()?;
        Ok(self.decoded_len())
    }

    fn advance(
        &mut self,
        consumed: usize,
        decoded: usize,
        state: State,
    ) -> Result<(), decoder::Error> {
        if decoded > u32::MAX as usize {
            return Err(decoder::Error);
        }
        let decoded = decoded as u32;
        self.decoded_len = self
            .decoded_len
            .checked_add(decoded)
            .ok_or(decoder::Error)?;
        self.consume(consumed, state);
        Ok(())
    }
}

const _: () = {
    assert!(core::mem::size_of::<Encoding>() == core::mem::size_of::<bool>());
    assert!(core::mem::size_of::<Completion>() == core::mem::size_of::<bool>());
    assert!(core::mem::size_of::<State>() == core::mem::size_of::<Option<decoder::Decoder>>());
    assert!(core::mem::align_of::<State>() == core::mem::align_of::<Option<decoder::Decoder>>());
};
