use std::{borrow::Borrow, mem, num::NonZero};

use o3::buffer;

use crate::{
    field::{
        head::{Error::Routing, Flags, MAX_HEADER_LINE_BYTES, Qualities, headers::Known},
        scan::{Bytes, Outcome},
    },
    h1::{
        field::{End, Limit, Line, Progress, syntax::Error},
        head::{
            self, Admission,
            line::{Parts, Request, Version},
            request::Fields,
        },
    },
    request::{self, Prefix, span::Span},
};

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
        Self::seed(request.end(), 0, Limit::new(count, MAX_HEADER_LINE_BYTES))
    }

    pub const fn fields(count: usize) -> Self {
        Self::new(0, Limit::new(count, MAX_HEADER_LINE_BYTES))
    }

    pub const fn field_start(&self) -> usize {
        self.line as usize
    }

    pub const fn next(&self) -> usize {
        (self.cursor as usize)
            .saturating_add(matches!(self.phase, Phase::ValueLf { .. } | Phase::EndLf) as usize)
    }

    fn seed(start: usize, seen: usize, limit: Limit) -> Result<Self, Error> {
        let start = Self::try_narrow(start)?;
        let seen = Self::try_narrow(seen)?;
        if seen > limit.count {
            return Err(Error::TooMany);
        }
        Ok(Self {
            seen,
            ..Self::new(start, limit)
        })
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
                Ok(Progress::End(End::new(self.cursor, wire)))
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
        let line = Line {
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
        let maximum = A::MAX_BYTES.min(head::MAX_BYTES);
        let input = &input[..len.min(maximum)];
        let mut line = self.line as usize;
        let mut seen = self.seen as usize;
        let limit = self.limit.count as usize;
        loop {
            let Some(rest) = input.get(line..) else {
                return self.more(line, seen, line, Phase::Name, len, maximum);
            };
            if seen >= limit {
                let mut tail = Self::seed(line, seen, self.limit).map_err(head::Error::Syntax)?;
                return match tail.read(rest) {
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
                };
            }
            let cap = rest.len().min(MAX_HEADER_LINE_BYTES + 2);
            let capped = &rest[..cap];
            let prefix = R::prefix(rest);
            let (slot, colon, known) = 'name: {
                let start = match prefix {
                    Prefix::User(slot, colon) => {
                        let name = rest.get(..colon).ok_or(head::Error::Point {
                            base: line,
                            relative: colon,
                            available: rest.len(),
                        })?;
                        break 'name (Some(slot), colon, Known::from_name(name));
                    }
                    Prefix::Miss(start) => {
                        if let Some((known, colon)) = Known::from_prefix(capped)
                            && start <= colon
                        {
                            break 'name (None, colon, Some(known));
                        }
                        start
                    }
                    Prefix::Short => 0,
                };
                let (colon, terminal) = match Bytes::new(capped).name(start) {
                    Outcome::Found(found) => found,
                    Outcome::Invalid { offset, actual } => {
                        return Err(head::Error::Name {
                            offset: point(line, offset, capped.len())?,
                            actual,
                        });
                    }
                    Outcome::Partial => {
                        return self.incomplete(line, seen, rest, Phase::Name, len, maximum);
                    }
                };
                if terminal == b'\r' {
                    if colon == 0 && capped.len() == 1 {
                        return self.more(line, seen, line, Phase::EndLf, len, maximum);
                    }
                    if colon == 0 && rest.starts_with(b"\r\n") {
                        let len = point(line, 2, input.len())?;
                        let fields = Self::try_narrow(line).map_err(head::Error::Syntax)?;
                        let wire =
                            NonZero::new(Self::try_narrow(len).map_err(head::Error::Syntax)?)
                                .ok_or(head::Error::Length { len })?;
                        return Ok(Some(End::new(fields, wire)));
                    }
                    return Err(head::Error::Ending {
                        start: line,
                        available: capped.len(),
                    });
                }
                if colon == 0 {
                    return Err(head::Error::Name {
                        offset: line,
                        actual: terminal,
                    });
                }
                let name = capped.get(..colon).ok_or(head::Error::Point {
                    base: line,
                    relative: colon,
                    available: capped.len(),
                })?;
                break 'name match prefix {
                    Prefix::Short => (R::slice(name), colon, Known::from_name(name)),
                    Prefix::Miss(_) | Prefix::User(_, _) => (None, colon, None),
                };
            };
            let at = colon.checked_add(1).ok_or(head::Error::Offset {
                base: line,
                relative: colon,
                suffix: 1,
                available: capped.len(),
            })?;
            let bytes = capped.get(at..).ok_or(head::Error::Offset {
                base: line,
                relative: colon,
                suffix: 1,
                available: capped.len(),
            })?;
            let mut encoding = None;
            let known = match known {
                Some(Known::AcceptEncoding) if slot.is_none() && !R::FULL && !NEGOTIATE => None,
                known => known,
            };
            let bounds = if let Some(known) = known {
                let bounds =
                    if slot.is_some() && R::ENCODING && matches!(known, Known::AcceptEncoding) {
                        match Qualities::scan_line(&mut fields.message, flags, bytes).map_err(
                            |cause| head::Error::Field {
                                start: line,
                                available: capped.len(),
                                cause,
                            },
                        )? {
                            Some((bounds, admitted)) => {
                                encoding = Some(admitted);
                                Some(bounds)
                            }
                            None => None,
                        }
                    } else {
                        known
                            .scan_line(fields, flags, bytes, version)
                            .map_err(|cause| head::Error::Field {
                                start: line,
                                available: capped.len(),
                                cause,
                            })?
                    };
                bounds.map(|bounds| (at + bounds.tail(), at + bounds.start(), at + bounds.end()))
            } else {
                match Bytes::new(capped).value(at) {
                    Outcome::Found(tail) if tail > MAX_HEADER_LINE_BYTES => {
                        return Err(head::Error::Limit {
                            observed: tail,
                            limit: MAX_HEADER_LINE_BYTES,
                        });
                    }
                    Outcome::Found(tail) => {
                        let (mut start, mut end) = (at, tail);
                        if slot.is_some() || A::FIELDS {
                            while start < end && matches!(capped.get(start), Some(b' ' | b'\t')) {
                                start += 1;
                            }
                            while end > start && matches!(capped.get(end - 1), Some(b' ' | b'\t')) {
                                end -= 1;
                            }
                        }
                        Some((tail, start, end))
                    }
                    Outcome::Invalid { offset, actual } => {
                        return Err(head::Error::Value {
                            offset: point(line, offset, capped.len())?,
                            actual,
                        });
                    }
                    Outcome::Partial => None,
                }
            };
            let Some((tail, start, end)) = bounds else {
                let raw = Self::try_narrow(point(line, at, capped.len())?)
                    .map_err(head::Error::Syntax)?;
                return self.incomplete(line, seen, rest, Phase::Value { raw }, len, maximum);
            };
            if matches!(known, Some(Known::Host)) || slot.is_some() || A::FIELDS {
                let span = Span::checked(point(line, start, capped.len())?, end - start)
                    .map_err(|cause| head::Error::Span(request::Error::Span(cause)))?;
                if matches!(known, Some(Known::Host)) {
                    fields.routing =
                        fields
                            .routing
                            .try_host(span)
                            .map_err(|cause| head::Error::Field {
                                start: line,
                                available: capped.len(),
                                cause: Routing(cause),
                            })?;
                }
                if slot.is_some() || A::FIELDS {
                    let value = capped.get(start..end).ok_or(head::Error::Point {
                        base: line,
                        relative: end,
                        available: capped.len(),
                    })?;
                    if let Some(slot) = slot {
                        R::set(raw, slot, value, span, encoding).map_err(head::Error::Header)?;
                    }
                    if A::FIELDS {
                        let name = capped.get(..colon).ok_or(head::Error::Point {
                            base: line,
                            relative: colon,
                            available: capped.len(),
                        })?;
                        permit
                            .field(name, value, span)
                            .map_err(head::Error::Admission)?;
                    }
                }
            }
            line = point(line, tail + 2, input.len())?;
            seen += 1;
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
            Phase::Value { raw } if rest.last() == Some(&b'\r') => {
                (point(line, observed - 1, len)?, Phase::ValueLf { raw })
            }
            phase => (point(line, observed, len)?, phase),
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
        self.line = Self::try_narrow(line).map_err(head::Error::Syntax)?;
        self.seen = Self::try_narrow(seen).map_err(head::Error::Syntax)?;
        self.cursor = Self::try_narrow(position).map_err(head::Error::Syntax)?;
        self.phase = phase;
        Ok(None)
    }
}

fn point<E, A>(base: usize, relative: usize, len: usize) -> Result<usize, head::Error<E, A>> {
    base.checked_add(relative).ok_or(head::Error::Point {
        base,
        relative,
        available: len,
    })
}

const _: () = assert!(mem::size_of::<Cursor>() == 28);
