use std::num::NonZero;

use crate::http::{
    field::{metadata::map::record, scan},
    uri::Source,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Byte {
        at: usize,
        byte: u8,
    },
    Escape {
        at: usize,
        first: Option<u8>,
        second: Option<u8>,
    },
}

impl Error {
    pub(in crate::http) fn relative(self, base: usize) -> Self {
        match self {
            Self::Byte { at, byte } => Self::Byte {
                at: at - base,
                byte,
            },
            Self::Escape { at, first, second } => Self::Escape {
                at: at - base,
                first,
                second,
            },
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::http) struct Plan {
    end: usize,
    query: Option<NonZero<usize>>,
}

impl Plan {
    pub(in crate::http) const fn new(end: usize, query: Option<NonZero<usize>>) -> Self {
        Self { end, query }
    }

    pub(in crate::http) const fn end(self) -> usize {
        self.end
    }

    pub(in crate::http) const fn query(self) -> Option<NonZero<usize>> {
        self.query
    }

    pub(in crate::http) fn path_end(self) -> usize {
        match self.query {
            None => self.end,
            Some(start) => start.get() - 1,
        }
    }
}

#[repr(transparent)]
pub(in crate::http) struct Scan<'a>(&'a [u8]);

impl<'a> Scan<'a> {
    pub(in crate::http) const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    /// Parses the whole input; reaching its end is a completed plan.
    pub(in crate::http) fn complete(self) -> Result<Plan, Error> {
        whole(self.0)
    }

    pub(in crate::http) fn front<const LINE: bool>(
        self,
        rest: &'a [u8],
    ) -> Result<&'a [u8], Error> {
        tail::<LINE, true, _>(self.0.len(), rest).map(|(end, _query)| end)
    }
}

/// Parses a complete path/query without joining its borrowed segments.
pub(in crate::http) fn complete_span(value: record::Span<'_>) -> Result<Plan, Error> {
    let (first, second) = value.parts();
    if second.is_empty() {
        return Scan::new(first).complete();
    }
    if first.is_empty() {
        return Scan::new(second).complete();
    }
    whole(value)
}

fn whole<'a>(value: impl Source<'a>) -> Result<Plan, Error> {
    let (_, query) = tail::<false, false, _>(value.len(), value.after::<{ scan::PATH }>())?;
    Ok(Plan {
        end: value.len(),
        query,
    })
}

fn tail<'a, const PREFIX: bool, const STOP: bool, S: Source<'a>>(
    len: usize,
    mut rest: S,
) -> Result<(S, Option<NonZero<usize>>), Error> {
    let mut query = None;
    loop {
        let Some(byte) = rest.get(0) else {
            return Ok((rest, query));
        };
        let at = len - rest.len();
        let next = match byte {
            b' ' if PREFIX => return Ok((rest, query)),
            b'?' if STOP => return Ok((rest, None)),
            b'?' => {
                query = NonZero::new(at + 1);
                rest.sub(1, rest.len())
            }
            b'%' => escape::<PREFIX, _>(at, rest)?,
            byte => return Err(Error::Byte { at, byte }),
        };
        let Some(next) = next else {
            return Ok((rest, query));
        };
        rest = if query.is_some() {
            next.after::<{ scan::QUERY }>()
        } else {
            next.after::<{ scan::PATH }>()
        };
    }
}

fn escape<'a, const PREFIX: bool, S: Source<'a>>(at: usize, rest: S) -> Result<Option<S>, Error> {
    let first = rest.get(1);
    let second = rest.get(2);
    if first.is_some_and(|byte| byte.is_ascii_hexdigit())
        && second.is_some_and(|byte| byte.is_ascii_hexdigit())
    {
        Ok(rest.sub(3, rest.len()))
    } else if PREFIX && second.is_none() && first.is_none_or(|byte| byte.is_ascii_hexdigit()) {
        Ok(None)
    } else {
        Err(Error::Escape { at, first, second })
    }
}

pub(crate) fn field<const LINE: bool>(bytes: &[u8], start: usize) -> Result<(&[u8], &[u8]), Error> {
    let rest = query_end::<LINE, true>(bytes, start)?;
    let value = &bytes[..bytes.len() - rest.len()];
    Ok((value, rest.strip_prefix(b"&").unwrap_or(rest)))
}

pub(crate) fn query_end<const LINE: bool, const FIELD: bool>(
    bytes: &[u8],
    start: usize,
) -> Result<&[u8], Error> {
    let after = |bytes| {
        if FIELD {
            scan::after::<{ scan::COMPONENT }>(bytes)
        } else {
            scan::after::<{ scan::QUERY }>(bytes)
        }
    };
    let mut rest = after(bytes);
    loop {
        let len = bytes.len() - rest.len();
        match rest {
            [] => return Ok(rest),
            [b'&', ..] if FIELD => return Ok(rest),
            [b' ', ..] if LINE => return Ok(rest),
            [b'%', ..] => {
                let Some(next) = escape::<LINE, _>(start + len, rest)? else {
                    return Ok(rest);
                };
                rest = after(next);
            }
            [byte, ..] => {
                return Err(Error::Byte {
                    at: start + len,
                    byte: *byte,
                });
            }
        }
    }
}

const _: () = assert!(core::mem::size_of::<Scan<'_>>() == core::mem::size_of::<&[u8]>());
const _: () = assert!(core::mem::size_of::<Plan>() == 2 * core::mem::size_of::<usize>());
