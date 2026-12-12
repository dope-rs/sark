use std::{borrow::Borrow, mem, num::NonZero, ops::ControlFlow};

use o3::buffer;

use crate::{
    field::head::{
        Error::Host,
        Flags,
        headers::{Bounds, Known},
    },
    field::{
        head::MAX_HEADER_LINE_BYTES,
        scan::{Bytes, Outcome},
    },
    h1::head::request::Admitted,
    h1::head::{Admission, line::Version, request::Fields},
    h1::{
        field::{self, End, Limit, Progress, syntax::Error},
        head::{
            self,
            line::{Parts, Request},
        },
        target,
    },
    payload::response::Method,
    request::{self, Prefix},
};

mod capture;
mod section;

use capture::Capture;
use section::Section;

type Parsed<E, A> = Result<Option<(End, Admitted)>, head::Error<E, A>>;

enum Read {
    Field(usize),
    More(Phase),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Name,
    Value { raw: u32 },
    ValueLf { raw: u32 },
    EndLf,
}

#[derive(Clone, Copy)]
pub struct Cursor {
    line: u32,
    cursor: u32,
    seen: u32,
    limit: Limit,
    phase: Phase,
}

impl Cursor {
    pub fn after<S: buffer::raw::Source, P: Borrow<Parts>>(
        request: &Request<S, P>,
        count: usize,
    ) -> Result<Self, Error> {
        Ok(Self::new(
            Self::try_narrow(request.end())?,
            Limit::new(count, MAX_HEADER_LINE_BYTES),
        ))
    }

    pub const fn fields(count: usize) -> Self {
        Self::new(0, Limit::new(count, MAX_HEADER_LINE_BYTES))
    }

    pub const fn field_start(&self) -> usize {
        self.line as usize
    }

    pub const fn next(&self) -> usize {
        (self.cursor as usize).saturating_add(self.phase.is_after_cr() as usize)
    }

    pub(in crate::h1) const fn new(start: u32, limit: Limit) -> Self {
        Self {
            line: start,
            cursor: start,
            seen: 0,
            limit,
            phase: Phase::Name,
        }
    }

    pub fn scan<R: request::Fields, A: Admission, const NEGOTIATE: bool>(
        &mut self,
        raw: &mut R::RawHeaders,
        permit: &mut A,
        fields: &mut Fields,
        flags: &mut Flags,
        input: &[u8],
        version: Version,
    ) -> Result<Option<End>, head::Error<R::Error, A::Error>> {
        let len = input.len();
        let cap = len.min(A::MAX_BYTES).min(head::MAX_BYTES);
        let pos = self.line as usize;
        let count = self.seen as usize;
        let Some(rest) = input[..cap].get(pos..) else {
            return self.more(pos, count, pos, Phase::Name, len, cap);
        };
        let mut section = Section {
            rest,
            len,
            cap,
            count,
        };
        let word = section.word();
        if let Some(stop) = section.stop(word, self.limit) {
            return section.finish(self, stop);
        }
        let prefix = R::prefix(section.rest);
        section.following::<R, A, NEGOTIATE>(
            self,
            &mut Capture {
                raw,
                permit,
                fields,
                flags,
                version,
            },
            word,
            prefix,
        )
    }

    pub fn request<R: request::Fields, A: Admission, const NEGOTIATE: bool>(
        line: &Request<&[u8], &Parts>,
        count: usize,
        method: Method,
        raw: &mut R::RawHeaders,
        permit: &mut A,
    ) -> Parsed<R::Error, A::Error> {
        let start = Self::try_narrow(line.end()).map_err(head::Error::Syntax)?;
        let limit = Limit::new(count, MAX_HEADER_LINE_BYTES);
        let bytes = line.as_ref();
        let len = bytes.len();
        let cap = len.min(A::MAX_BYTES).min(head::MAX_BYTES);
        let rest = bytes[..cap]
            .get(line.end()..)
            .ok_or(head::Error::Length { len })?;
        let mut section = Section {
            rest,
            len,
            cap,
            count: 0,
        };
        let mut host = target::Request::default();
        loop {
            let word = section.word();
            if let Some(stop) = section.stop(word, limit) {
                return match section.finish(&mut Self::new(start, limit), stop)? {
                    Some(end) => Ok(Some((end, Admitted::from_host(line, host)?))),
                    None => Ok(None),
                };
            }
            let prefix = R::prefix(section.rest);
            let slot = match (word.is_some_and(Known::is_host), prefix) {
                (true, Prefix::Miss(start)) if start < 5 => None,
                (true, Prefix::User(slot, 4)) => Some(slot),
                (true, Prefix::Short) => R::slice(&section.rest[..4]),
                _ => {
                    let mut fields = Fields::with_host(host);
                    let mut flags = Flags::default();
                    let mut capture = Capture::<R, A> {
                        raw,
                        permit,
                        fields: &mut fields,
                        flags: &mut flags,
                        version: line.version(),
                    };
                    return match section.following::<R, A, NEGOTIATE>(
                        &mut Self::new(start, limit),
                        &mut capture,
                        word,
                        prefix,
                    )? {
                        Some(end) => Ok(Some((end, fields.try_admit(line, method)?))),
                        None => Ok(None),
                    };
                }
            };
            let pos = section.pos();
            let capped = &section.rest[..section.rest.len().min(MAX_HEADER_LINE_BYTES + 2)];
            let failure = |cause| head::Error::Field {
                start: pos,
                available: capped.len(),
                cause,
            };
            let Some(bounds) = Bounds::host(&capped[5..]).map_err(failure)? else {
                let phase = Phase::Value {
                    raw: (pos + 5) as u32,
                };
                section.partial::<R::Error, A::Error>(&mut Self::new(start, limit), phase)?;
                return Ok(None);
            };
            let span = bounds.span(pos + 5);
            host.record(span.is_empty(), Some(span))
                .map_err(Host)
                .map_err(failure)?;
            if slot.is_some() || A::FIELDS {
                capture::set::<R, A>((raw, permit), slot, capped, 5, pos, span, None)?;
            }
            section.advance(5 + bounds.tail());
        }
    }

    fn at_limit<E, A>(
        &mut self,
        line: usize,
        seen: usize,
        rest: &[u8],
        len: usize,
        maximum: usize,
    ) -> Result<Option<End>, head::Error<E, A>> {
        let limit = self.limit.count as usize;
        let mut tail = Self {
            seen: seen as u32,
            ..Self::new(line as u32, self.limit)
        };
        match tail.read(rest) {
            Ok(Progress::End(end)) => Ok(Some(end)),
            Ok(Progress::More) => {
                if len > maximum {
                    return Err(head::Error::Length { len });
                }
                *self = tail;
                Ok(None)
            }
            Ok(Progress::Field(_)) | Err(Error::TooMany) => Err(head::Error::Fields {
                actual: seen.saturating_add(1),
                limit,
            }),
            Err(cause) => Err(head::Error::Syntax(cause)),
        }
    }

    fn incomplete<E, A>(
        &mut self,
        line: usize,
        seen: usize,
        rest: &[u8],
        phase: Phase,
        len: usize,
        maximum: usize,
    ) -> Result<Option<End>, head::Error<E, A>> {
        let observed = rest.len();
        let limit = MAX_HEADER_LINE_BYTES;
        if observed > limit && !(observed == limit + 1 && rest.last() == Some(&b'\r')) {
            return Err(head::Error::Limit { observed, limit });
        }
        let (position, phase) = match phase {
            Phase::EndLf => (line, Phase::EndLf),
            Phase::Value { raw } if rest.last() == Some(&b'\r') => {
                (line + observed - 1, Phase::ValueLf { raw })
            }
            phase => (line + observed, phase),
        };
        self.more(line, seen, position, phase, len, maximum)
    }

    fn more<E, A>(
        &mut self,
        line: usize,
        seen: usize,
        position: usize,
        phase: Phase,
        len: usize,
        maximum: usize,
    ) -> Result<Option<End>, head::Error<E, A>> {
        if len > maximum {
            return Err(head::Error::Length { len });
        }
        self.line = line as u32;
        self.seen = seen as u32;
        self.cursor = position as u32;
        self.phase = phase;
        Ok(None)
    }

    pub fn read(&mut self, bytes: &[u8]) -> Result<Progress, Error> {
        let base = (self.cursor as usize)
            .checked_add(usize::from(matches!(
                self.phase,
                Phase::ValueLf { .. } | Phase::EndLf
            )))
            .ok_or(Error::TooLarge)?;
        let Some(&byte) = bytes.first() else {
            return Ok(Progress::More);
        };
        match self.phase {
            Phase::Name if self.cursor == self.line && byte == b'\r' => {
                self.ending(bytes.get(1).copied())
            }
            Phase::Name => match Bytes::new(bytes).name(0) {
                Outcome::Found((colon, b':')) => {
                    let at = base.checked_add(colon).ok_or(Error::TooLarge)?;
                    if at == self.line as usize {
                        return Err(Error::Name {
                            offset: at,
                            actual: b':',
                        });
                    }
                    let raw = Self::try_narrow(at.checked_add(1).ok_or(Error::TooLarge)?)?;
                    self.value(bytes, base, colon + 1, raw)
                }
                Outcome::Found((offset, actual)) | Outcome::Invalid { offset, actual } => {
                    Err(Error::Name {
                        offset: base.checked_add(offset).ok_or(Error::TooLarge)?,
                        actual,
                    })
                }
                Outcome::Partial => self.partial(
                    base.checked_add(bytes.len()).ok_or(Error::TooLarge)?,
                    Phase::Name,
                ),
            },
            Phase::Value { raw } => self.value(bytes, base, 0, raw),
            Phase::ValueLf { raw } if byte == b'\n' => self.admit(raw, self.cursor),
            Phase::ValueLf { .. } => Err(Error::Value {
                offset: base,
                actual: byte,
            }),
            Phase::EndLf => self.ending(Some(byte)),
        }
    }

    fn value(
        &mut self,
        bytes: &[u8],
        base: usize,
        pos: usize,
        raw: u32,
    ) -> Result<Progress, Error> {
        match Bytes::new(bytes).value(pos) {
            Outcome::Found(end) => self.admit(
                raw,
                Self::try_narrow(base.checked_add(end).ok_or(Error::TooLarge)?)?,
            ),
            Outcome::Invalid { offset, actual } => Err(Error::Value {
                offset: base.checked_add(offset).ok_or(Error::TooLarge)?,
                actual,
            }),
            Outcome::Partial if bytes.last() == Some(&b'\r') => self.partial(
                base.checked_add(bytes.len() - 1).ok_or(Error::TooLarge)?,
                Phase::ValueLf { raw },
            ),
            Outcome::Partial => self.partial(
                base.checked_add(bytes.len()).ok_or(Error::TooLarge)?,
                Phase::Value { raw },
            ),
        }
    }

    fn ending(&mut self, byte: Option<u8>) -> Result<Progress, Error> {
        let lf = self.cursor.checked_add(1).ok_or(Error::TooLarge)?;
        match byte {
            Some(b'\n') => {
                let wire = NonZero::<u32>::MIN.checked_add(lf).ok_or(Error::TooLarge)?;
                Ok(Progress::End(End::new(wire)))
            }
            Some(actual) => Err(Error::Ending {
                offset: lf as usize,
                actual,
            }),
            None => self.partial(self.cursor as usize, Phase::EndLf),
        }
    }

    fn admit(&mut self, raw: u32, end: u32) -> Result<Progress, Error> {
        let next = end.checked_add(2).ok_or(Error::TooLarge)?;
        if end - self.line > self.limit.line_bytes {
            return Err(Error::TooLong);
        }
        if self.seen == self.limit.count {
            return Err(Error::TooMany);
        }
        let line = field::Line {
            start: self.line,
            raw,
            end,
        };
        self.line = next;
        self.cursor = next;
        self.seen += 1;
        self.phase = Phase::Name;
        Ok(Progress::Field(line))
    }

    fn partial(&mut self, cursor: usize, phase: Phase) -> Result<Progress, Error> {
        let cursor = Self::try_narrow(cursor)?;
        if cursor - self.line > self.limit.line_bytes {
            return Err(Error::TooLong);
        }
        self.cursor = cursor;
        self.phase = phase;
        Ok(Progress::More)
    }

    fn try_narrow(value: usize) -> Result<u32, Error> {
        u32::try_from(value).or(Err(Error::TooLarge))
    }
}

impl Phase {
    const fn is_after_cr(self) -> bool {
        matches!(self, Self::ValueLf { .. } | Self::EndLf)
    }
}

const _: () = assert!(mem::size_of::<Cursor>() == 28);
const _: () = assert!(head::MAX_BYTES < u32::MAX as usize);

fn delimiter<E, A>(
    bytes: &[u8],
    colon: usize,
    line: usize,
) -> Result<ControlFlow<Phase, usize>, head::Error<E, A>> {
    match bytes.get(colon) {
        Some(b':') if colon != 0 => Ok(ControlFlow::Continue(colon + 1)),
        None => Ok(ControlFlow::Break(Phase::Name)),
        Some(b'\r') if colon == 0 && bytes.len() == 1 => Ok(ControlFlow::Break(Phase::EndLf)),
        Some(b'\r') => Err(head::Error::Ending {
            start: line,
            available: bytes.len(),
        }),
        Some(&actual) => Err(head::Error::Name {
            offset: line + colon,
            actual,
        }),
    }
}
