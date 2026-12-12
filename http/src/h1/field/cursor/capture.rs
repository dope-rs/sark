use std::ops::ControlFlow;

use crate::{
    field::{
        head::{
            Error::Host,
            Flags, MAX_HEADER_LINE_BYTES, Qualities,
            headers::{Bounds, Known},
        },
        scan::{Bytes, Outcome},
        trim_ows_end, trim_ows_start,
    },
    h1::{
        field::cursor::{Phase, Read, delimiter},
        head::{self, Admission, line::Version, request::Fields},
    },
    request::{self, Prefix, span::Span},
};

type Scanned<E, A> = Result<Read, head::Error<E, A>>;

pub(super) struct Capture<'a, R: request::Fields, A> {
    pub(super) raw: &'a mut R::RawHeaders,
    pub(super) permit: &'a mut A,
    pub(super) fields: &'a mut Fields,
    pub(super) flags: &'a mut Flags,
    pub(super) version: Version,
}

impl<R: request::Fields, A: Admission> Capture<'_, R, A> {
    pub(super) fn read<const NEGOTIATE: bool>(
        &mut self,
        rest: &[u8],
        pos: usize,
        prefix: Prefix<R::Header>,
        probe: Option<u64>,
    ) -> Scanned<R::Error, A::Error> {
        let capped = &rest[..rest.len().min(MAX_HEADER_LINE_BYTES + 2)];
        let (slot, kind, bytes) = match prefix {
            Prefix::Miss(start) => {
                let (kind, end) = Known::probe::<true>(capped, probe);
                let end = usize::from(end);
                if kind.is_some() && start < end {
                    (None, kind, &capped[end..])
                } else {
                    let start = start.max(end);
                    let Some(raw) = capped.get(start..) else {
                        return Ok(Read::More(Phase::Name));
                    };
                    if start != 0
                        && let [b':', value @ ..] = raw
                    {
                        (None, None, value)
                    } else {
                        let (name, _) = Bytes::new(raw).token();
                        let at = match delimiter(capped, start + name.len(), pos)? {
                            ControlFlow::Continue(at) => at,
                            ControlFlow::Break(phase) => return Ok(Read::More(phase)),
                        };
                        (None, None, &capped[at..])
                    }
                }
            }
            Prefix::User(slot, colon) => {
                let name = rest.get(..colon).ok_or(head::Error::Point {
                    base: pos,
                    relative: colon,
                    available: rest.len(),
                })?;
                let bytes = capped.get(colon + 1..).ok_or(head::Error::Offset {
                    base: pos,
                    relative: colon,
                    suffix: 1,
                    available: capped.len(),
                })?;
                (Some(slot), Known::from_name(name), bytes)
            }
            Prefix::Short => {
                let (name, _) = Bytes::new(capped).token();
                let at = match delimiter(capped, name.len(), pos)? {
                    ControlFlow::Continue(at) => at,
                    ControlFlow::Break(phase) => {
                        return Ok(Read::More(phase));
                    }
                };
                (R::slice(name), Known::from_name(name), &capped[at..])
            }
        };
        let at = capped.len() - bytes.len();
        let take = slot.is_some() || A::FIELDS;
        let kind = match kind {
            Some(Known::AcceptEncoding) if slot.is_none() && !R::FULL && !NEGOTIATE => None,
            kind => kind,
        };
        let tail = if let Some(kind) = kind {
            let failure = |cause| head::Error::Field {
                start: pos,
                available: capped.len(),
                cause,
            };
            let mut encoding = None;
            let bounds = match kind {
                Known::Host => {
                    let Some(bounds) = Bounds::host(bytes).map_err(failure)? else {
                        return Ok(Read::More(Phase::Value {
                            raw: (pos + at) as u32,
                        }));
                    };
                    self.fields
                        .routing
                        .record_host(bounds.span(pos + at))
                        .map_err(Host)
                        .map_err(failure)?;
                    Some(bounds)
                }
                Known::AcceptEncoding if slot.is_some() && R::ENCODING => {
                    Qualities::scan_line(&mut self.fields.message, self.flags, bytes)
                        .map_err(failure)?
                        .map(|(bounds, value)| {
                            encoding = Some(value);
                            bounds
                        })
                }
                kind => kind
                    .scan_line(self.fields, self.flags, bytes, self.version)
                    .map_err(failure)?,
            };
            let Some(bounds) = bounds else {
                let phase = Phase::Value {
                    raw: (pos + at) as u32,
                };
                return Ok(Read::More(phase));
            };
            if take {
                set::<R, A>(
                    (self.raw, self.permit),
                    slot,
                    capped,
                    at,
                    pos,
                    bounds.span(pos + at),
                    encoding,
                )?;
            }
            at + bounds.tail()
        } else {
            match Bytes::new(capped).value(at) {
                Outcome::Found(tail) => {
                    if take {
                        let trimmed = trim_ows_start(&capped[at..tail]);
                        let start = tail - trimmed.len();
                        let end = start + trim_ows_end(trimmed).len();
                        let span = Bounds::new(tail, start, end).span(pos);
                        set::<R, A>((self.raw, self.permit), slot, capped, at, pos, span, None)?;
                    }
                    tail
                }
                Outcome::Partial => {
                    let phase = Phase::Value {
                        raw: (pos + at) as u32,
                    };
                    return Ok(Read::More(phase));
                }
                Outcome::Invalid { offset, actual } => {
                    return Err(head::Error::Value {
                        offset: pos + offset,
                        actual,
                    });
                }
            }
        };
        Ok(Read::Field(tail))
    }
}

pub(super) fn set<R: request::Fields, A: Admission>(
    (raw, permit): (&mut R::RawHeaders, &mut A),
    slot: Option<R::Header>,
    bytes: &[u8],
    at: usize,
    base: usize,
    span: Span,
    encoding: Option<Qualities>,
) -> Result<(), head::Error<R::Error, A::Error>> {
    let start = span.start() - base;
    let end = start + span.len();
    let value = bytes.get(start..end).ok_or(head::Error::Point {
        base,
        relative: end,
        available: bytes.len(),
    })?;
    if let Some(slot) = slot {
        R::set(raw, slot, value, span, encoding).map_err(head::Error::Header)?;
    }
    if A::FIELDS {
        let name = bytes.get(..at - 1).ok_or(head::Error::Point {
            base,
            relative: at - 1,
            available: bytes.len(),
        })?;
        permit
            .field(name, value, span)
            .map_err(head::Error::Admission)?;
    }
    Ok(())
}
