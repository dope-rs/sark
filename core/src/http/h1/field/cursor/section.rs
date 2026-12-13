use core::{num::NonZero, ops::ControlFlow};

use crate::http::{
    field::head::MAX_HEADER_LINE_BYTES,
    h1::{
        field::{
            Cursor, End, Limit, Progress,
            cursor::{Capture, Phase, Read},
            syntax::Error,
        },
        head::{self, Admission},
    },
};
use crate::request::{self, Prefix};

type Scan<E, A> = Result<ControlFlow<End, Phase>, head::Error<E, A>>;

pub(super) enum Stop {
    End,
    Limit,
}

pub(super) struct Section<'a> {
    pub(super) rest: &'a [u8],
    pub(super) len: usize,
    pub(super) cap: usize,
    pub(super) count: u32,
    pub(super) limit: Limit,
}

impl Section<'_> {
    pub(super) fn following<R: request::Fields, A: Admission, const NEGOTIATE: bool>(
        &mut self,
        capture: &mut Capture<'_, R, A>,
        mut word: Option<u64>,
        mut prefix: Prefix<R::Header>,
    ) -> Scan<R::Error, A::Error> {
        loop {
            match capture.read::<NEGOTIATE>(self.rest, self.pos(), prefix, word)? {
                Read::More(phase) => {
                    self.partial()?;
                    return Ok(ControlFlow::Continue(match phase {
                        Phase::Value { raw } if self.rest.last() == Some(&b'\r') => {
                            Phase::ValueLf { raw }
                        }
                        phase => phase,
                    }));
                }
                Read::Field(tail) => self.advance(tail),
            }
            word = self.word();
            prefix = match self.probe::<R>(word) {
                ControlFlow::Break(stop) => return self.finish(stop),
                ControlFlow::Continue(field) => field,
            };
        }
    }

    pub(super) fn pos(&self) -> usize {
        self.cap - self.rest.len()
    }

    pub(super) fn word(&self) -> Option<u64> {
        self.rest.first_chunk().copied().map(u64::from_le_bytes)
    }

    pub(super) fn probe<R: request::Fields>(
        &self,
        word: Option<u64>,
    ) -> ControlFlow<Stop, Prefix<R::Header>> {
        let blank = match word {
            Some(word) => word as u16 == u16::from_le_bytes(*b"\r\n"),
            None => self.rest.starts_with(b"\r\n"),
        };
        if blank {
            ControlFlow::Break(Stop::End)
        } else if self.count >= self.limit.count {
            ControlFlow::Break(Stop::Limit)
        } else {
            ControlFlow::Continue(R::prefix(self.rest))
        }
    }

    pub(super) fn finish<E, A>(&self, stop: Stop) -> Scan<E, A> {
        let line = self.pos() as u32;
        if let Stop::End = stop {
            return Ok(ControlFlow::Break(End::new(
                NonZero::<u32>::MIN.saturating_add(line + 1),
            )));
        }
        let mut tail = Cursor {
            seen: self.count,
            ..Cursor::new(line, self.limit)
        };
        let mut rest = self.rest;
        match tail.read(&mut rest) {
            Ok(Progress::End(end)) => Ok(ControlFlow::Break(end)),
            Ok(Progress::More) => {
                Cursor::pending(self.len, self.cap)?;
                Ok(ControlFlow::Continue(tail.phase))
            }
            Ok(Progress::Field(_)) | Err(Error::TooMany) => Err(head::Error::Fields {
                actual: (self.count as usize).saturating_add(1),
                limit: self.limit.count as usize,
            }),
            Err(cause) => Err(head::Error::Syntax(cause)),
        }
    }

    pub(super) fn partial<E, A>(&self) -> Result<(), head::Error<E, A>> {
        let observed = self.rest.len();
        let limit = MAX_HEADER_LINE_BYTES;
        if observed > limit && !(observed == limit + 1 && self.rest.last() == Some(&b'\r')) {
            return Err(head::Error::Limit { observed, limit });
        }
        Cursor::pending(self.len, self.cap)
    }

    pub(super) fn advance(&mut self, tail: usize) {
        self.rest = &self.rest[tail + 2..];
        self.count += 1;
    }
}
