use core::num::NonZero;

use crate::{
    field::{
        head::{self as semantics, headers},
        scan::{Bytes, Outcome},
    },
    h1::{
        field::{Cursor, End, Entry, Progress, cursor::Phase, syntax},
        head::{self, Admission, line::Version, request::Fields},
    },
    request::{self, Prefix, span::Span},
};

pub fn apply<R: request::Fields, A: Admission, const NEGOTIATE: bool>(
    raw: &mut R::RawHeaders,
    admission: &mut A,
    fields: &mut Fields,
    flags: &mut semantics::Flags,
    entry: Entry<'_>,
    version: Version,
) -> Result<(), head::Error<R::Error, A::Error>> {
    let slot = R::slice(entry.name());
    let known = headers::Known::from_name(entry.name());
    let mut encoding = None;
    if let Some(known) = known {
        let skip = matches!(known, headers::Known::AcceptEncoding)
            && slot.is_none()
            && !R::FULL
            && !NEGOTIATE;
        if !skip {
            encoding = if R::ENCODING && matches!(known, headers::Known::AcceptEncoding) {
                semantics::AcceptEncoding::try_apply(fields, flags, entry.value()).map(Some)
            } else {
                known.apply(fields, flags, entry.value(), version).map(|()| None)
            }
            .map_err(|cause| head::Error::Field {
                start: entry.line_span().start(),
                available: entry.line_span().len(),
                cause,
            })?;
        }
        if matches!(known, headers::Known::Host) {
            fields.routing = fields.routing.try_host(entry.value_span()).map_err(|cause| {
                head::Error::Field {
                    start: entry.line_span().start(),
                    available: entry.line_span().len(),
                    cause: semantics::Error::Routing(cause),
                }
            })?;
        }
    }
    if let Some(slot) = slot {
        match encoding {
            Some(encoding) => R::set_encoding(
                raw, slot, entry.value(), entry.value_span(), encoding,
            ),
            None => R::set(raw, slot, entry.value(), entry.value_span()),
        }
        .map_err(head::Error::Header)?;
    }
    if A::FIELDS {
        admission
            .field(entry.name(), entry.value(), entry.value_span())
            .map_err(head::Error::Admission)?;
    }
    Ok(())
}

pub fn read<R: request::Fields, A: Admission, const NEGOTIATE: bool>(
    raw: &mut R::RawHeaders,
    admission: &mut A,
    fields: &mut Fields,
    flags: &mut semantics::Flags,
    cursor: &mut Cursor,
    input: &[u8],
    version: Version,
) -> Result<Option<End>, head::Error<R::Error, A::Error>> {
    let available = input.len();
    let maximum = A::MAX_BYTES.min(head::MAX_BYTES);
    let input = &input[..available.min(maximum)];
    let mut line = cursor.line as usize;
    let mut seen = cursor.seen as usize;
    let limit = cursor.limit.count as usize;
    loop {
        let Some(rest) = input.get(line..) else {
            return more(cursor, line, seen, line, Phase::Name, available, maximum);
        };
        if seen >= limit {
            let mut tail = Cursor::seed(line, seen, cursor.limit).map_err(head::Error::Syntax)?;
            return match tail.read(rest) {
                Ok(Progress::End(end)) => Ok(Some(end)),
                Ok(Progress::More) => {
                    if available > maximum {
                        return Err(head::Error::Length { len: available });
                    }
                    *cursor = tail;
                    Ok(None)
                }
                Ok(Progress::Field(_)) | Err(syntax::Error::TooMany) => {
                    Err(head::Error::Fields { actual: seen.saturating_add(1), limit })
                }
                Err(cause) => Err(head::Error::Syntax(cause)),
            };
        }
        let cap = rest.len().min(semantics::MAX_HEADER_LINE_BYTES + 2);
        let capped = &rest[..cap];
        let prefix = R::prefix(rest);
        let (slot, colon, known) = 'name: {
            let start = match prefix {
                Prefix::User(slot, colon) => {
                    let name = rest.get(..colon).ok_or(head::Error::Point {
                        base: line, relative: colon, available: rest.len(),
                    })?;
                    break 'name (Some(slot), colon, headers::Known::from_name(name));
                }
                Prefix::Miss(start) => {
                    if let Some((known, colon)) = headers::Known::from_prefix(capped)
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
                    return incomplete(
                        cursor, line, seen, rest, Phase::Name, available, maximum,
                    );
                }
            };
            if terminal == b'\r' {
                if colon == 0 && capped.len() == 1 {
                    return more(
                        cursor, line, seen, line, Phase::EndLf, available, maximum,
                    );
                }
                if colon == 0 && rest.starts_with(b"\r\n") {
                    let len = point(line, 2, input.len())?;
                    let fields = Cursor::try_narrow(line).map_err(head::Error::Syntax)?;
                    let wire = NonZero::new(
                        Cursor::try_narrow(len).map_err(head::Error::Syntax)?
                    ).ok_or(head::Error::Length { len })?;
                    return Ok(Some(End::new(fields, wire)));
                }
                return Err(head::Error::Ending { start: line, available: capped.len() });
            }
            if colon == 0 {
                return Err(head::Error::Name { offset: line, actual: terminal });
            }
            let name = capped.get(..colon).ok_or(head::Error::Point {
                base: line, relative: colon, available: capped.len(),
            })?;
            break 'name match prefix {
                Prefix::Short => (R::slice(name), colon, headers::Known::from_name(name)),
                Prefix::Miss(_) | Prefix::User(_, _) => (None, colon, None),
            };
        };
        let value_start = colon.checked_add(1).ok_or(head::Error::Offset {
            base: line, relative: colon, suffix: 1, available: capped.len(),
        })?;
        let value_input = capped.get(value_start..).ok_or(head::Error::Offset {
            base: line, relative: colon, suffix: 1, available: capped.len(),
        })?;
        let mut encoding = None;
        let known = match known {
            Some(headers::Known::AcceptEncoding) if slot.is_none() && !R::FULL && !NEGOTIATE => None,
            known => known,
        };
        let (tail, mut start, mut end) = if let Some(known) = known {
            let bounds = if slot.is_some() && R::ENCODING
                && matches!(known, headers::Known::AcceptEncoding)
            {
                match semantics::AcceptEncoding::scan_line(fields, flags, value_input)
                    .map_err(|cause| head::Error::Field {
                        start: line, available: capped.len(), cause,
                    })?
                {
                    Some((bounds, admitted)) => {
                        encoding = Some(admitted);
                        Some(bounds)
                    }
                    None => None,
                }
            } else {
                known.scan_line(fields, flags, value_input, version)
                    .map_err(|cause| head::Error::Field {
                        start: line, available: capped.len(), cause,
                    })?
            };
            let Some(bounds) = bounds else {
                return incomplete(
                    cursor, line, seen, rest, Phase::Value {
                        raw: Cursor::try_narrow(point(line, value_start, capped.len())?)
                            .map_err(head::Error::Syntax)?,
                    },
                    available, maximum,
                );
            };
            (
                value_start + bounds.tail(),
                value_start + bounds.start(),
                value_start + bounds.end(),
            )
        } else {
            let tail = match Bytes::new(capped).value(value_start) {
                Outcome::Found(tail) => tail,
                Outcome::Invalid { offset, actual } => {
                    return Err(head::Error::Value {
                        offset: point(line, offset, capped.len())?, actual,
                    });
                }
                Outcome::Partial => {
                    return incomplete(
                        cursor, line, seen, rest, Phase::Value {
                        raw: Cursor::try_narrow(point(line, value_start, capped.len())?)
                            .map_err(head::Error::Syntax)?,
                    },
                        available, maximum,
                    );
                }
            };
            if tail > semantics::MAX_HEADER_LINE_BYTES {
                return Err(head::Error::Limit {
                    observed: tail, limit: semantics::MAX_HEADER_LINE_BYTES,
                });
            }
            (tail, value_start, tail)
        };
        if slot.is_some() || A::FIELDS {
            while start < end && matches!(capped.get(start), Some(b' ' | b'\t')) {
                start += 1;
            }
            while end > start && matches!(capped.get(end - 1), Some(b' ' | b'\t')) {
                end -= 1;
            }
        }
        if matches!(known, Some(headers::Known::Host)) || slot.is_some() || A::FIELDS {
            let span = Span::checked(point(line, start, capped.len())?, end - start)
                .map_err(|cause| head::Error::Span(request::Error::Span(cause)))?;
            if matches!(known, Some(headers::Known::Host)) {
                fields.routing = fields.routing.try_host(span).map_err(|cause| {
                    head::Error::Field {
                        start: line, available: capped.len(), cause: semantics::Error::Routing(cause),
                    }
                })?;
            }
            if slot.is_some() || A::FIELDS {
                let value = capped.get(start..end).ok_or(head::Error::Point {
                    base: line, relative: end, available: capped.len(),
                })?;
                if let Some(slot) = slot {
                    match encoding {
                        Some(encoding) => R::set_encoding(raw, slot, value, span, encoding),
                        None => R::set(raw, slot, value, span),
                    }
                    .map_err(head::Error::Header)?;
                }
                if A::FIELDS {
                    let name = capped.get(..colon).ok_or(head::Error::Point {
                        base: line, relative: colon, available: capped.len(),
                    })?;
                    admission.field(name, value, span).map_err(head::Error::Admission)?;
                }
            }
        }
        line = point(line, tail + 2, input.len())?;
        seen += 1;
    }
}

fn point<E, A>(base: usize, relative: usize, available: usize)
    -> Result<usize, head::Error<E, A>>
{
    base.checked_add(relative).ok_or(head::Error::Point { base, relative, available })
}

fn incomplete<E, A>(
    cursor: &mut Cursor,
    line: usize,
    seen: usize,
    rest: &[u8],
    phase: Phase,
    available: usize,
    maximum: usize,
) -> Result<Option<End>, head::Error<E, A>> {
    let observed = rest.len();
    let limit = semantics::MAX_HEADER_LINE_BYTES;
    if observed > limit && !(observed == limit + 1 && rest.last() == Some(&b'\r')) {
        return Err(head::Error::Limit { observed, limit });
    }
    let (position, phase) = match phase {
        Phase::Value { raw } if rest.last() == Some(&b'\r') => (
            point(line, observed - 1, available)?,
            Phase::ValueLf { raw },
        ),
        phase => (point(line, observed, available)?, phase),
    };
    more(cursor, line, seen, position, phase, available, maximum)
}

fn more<E, A>(
    cursor: &mut Cursor,
    line: usize,
    seen: usize,
    position: usize,
    phase: Phase,
    available: usize,
    maximum: usize,
) -> Result<Option<End>, head::Error<E, A>> {
    if available > maximum {
        return Err(head::Error::Length { len: available });
    }
    cursor.line = Cursor::try_narrow(line).map_err(head::Error::Syntax)?;
    cursor.seen = Cursor::try_narrow(seen).map_err(head::Error::Syntax)?;
    cursor.cursor = Cursor::try_narrow(position).map_err(head::Error::Syntax)?;
    cursor.phase = phase;
    Ok(None)
}
