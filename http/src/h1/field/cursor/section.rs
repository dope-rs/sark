use core::{num::NonZero, ops::ControlFlow};

use crate::h1::field::cursor::{Capture, Phase, Read};
use crate::{
    h1::{
        field::{Cursor, End, Limit},
        head::{self, Admission},
    },
    request::{self, Prefix},
};

pub(super) enum Stop {
    End,
    Limit,
}

pub(super) struct Section<'a> {
    pub(super) rest: &'a [u8],
    pub(super) len: usize,
    pub(super) cap: usize,
    pub(super) count: usize,
}

impl Section<'_> {
    pub(super) fn following<R: request::Fields, A: Admission, const NEGOTIATE: bool>(
        &mut self,
        cursor: &mut Cursor,
        capture: &mut Capture<'_, R, A>,
        mut word: Option<u64>,
        mut prefix: Prefix<R::Header>,
    ) -> Result<Option<End>, head::Error<R::Error, A::Error>> {
        loop {
            match capture.read::<NEGOTIATE>(self.rest, self.pos(), prefix, word)? {
                Read::More(phase) => return self.partial(cursor, phase),
                Read::Field(tail) => self.advance(tail),
            }
            word = self.word();
            prefix = match self.probe::<R>(cursor.limit, word) {
                ControlFlow::Break(stop) => return self.finish(cursor, stop),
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
        limit: Limit,
        word: Option<u64>,
    ) -> ControlFlow<Stop, Prefix<R::Header>> {
        let blank = match word {
            Some(word) => word as u16 == u16::from_le_bytes(*b"\r\n"),
            None => self.rest.starts_with(b"\r\n"),
        };
        if blank {
            ControlFlow::Break(Stop::End)
        } else if self.count >= limit.count as usize {
            ControlFlow::Break(Stop::Limit)
        } else {
            ControlFlow::Continue(R::prefix(self.rest))
        }
    }

    pub(super) fn finish<E, A>(
        &self,
        cursor: &mut Cursor,
        stop: Stop,
    ) -> Result<Option<End>, head::Error<E, A>> {
        match stop {
            Stop::End => Ok(Some(End::new(
                NonZero::<u32>::MIN.saturating_add(self.pos() as u32 + 1),
            ))),
            Stop::Limit => cursor.at_limit(self.pos(), self.count, self.rest, self.len, self.cap),
        }
    }

    pub(super) fn partial<E, A>(
        &self,
        cursor: &mut Cursor,
        phase: Phase,
    ) -> Result<Option<End>, head::Error<E, A>> {
        cursor.incomplete(self.pos(), self.count, self.rest, phase, self.len, self.cap)
    }

    pub(super) fn advance(&mut self, tail: usize) {
        self.rest = &self.rest[tail + 2..];
        self.count += 1;
    }
}
