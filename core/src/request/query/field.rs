use crate::{
    http::field::text::{self, IntError},
    request::{
        query::{Entries, Entry, NumberError, Syntax, offset},
        span,
    },
};

pub struct Field<'s, 'a, const WIRE: bool, P, const MATCHED: bool = false> {
    entries: &'s mut Entries<'a, WIRE, P>,
    suffix: &'a [u8],
}

impl<'s, 'a, const WIRE: bool, P: Syntax, const MATCHED: bool> Field<'s, 'a, WIRE, P, MATCHED> {
    pub(super) fn new(suffix: &'a [u8], entries: &'s mut Entries<'a, WIRE, P>) -> Self {
        Self { entries, suffix }
    }

    /// The request offset of this field's name.
    pub fn start(&self) -> usize {
        offset(self.entries.origin, self.entries.rest)
    }

    /// The entries and the bytes from this field's value to the end of the query.
    fn open(self) -> (&'s mut Entries<'a, WIRE, P>, &'a [u8]) {
        let Self { entries, suffix } = self;
        let value = if MATCHED {
            suffix
        } else {
            entries.checked(
                entries.rest.len() - suffix.len(),
                suffix.strip_prefix(b"=").unwrap_or(suffix),
            )
        };
        (entries, value)
    }

    pub fn read(self) -> Entry<'a, WIRE> {
        let (entries, value) = self.open();
        let (field, rest) = entries.policy.split(value, offset(entries.origin, value));
        entries.rest = rest;
        Entry {
            bytes: field,
            origin: entries.origin,
        }
    }

    /// Returns a complete integer, using two's complement for signed values.
    pub fn take_integer<const MAX: u64, const SIGNED: bool, const CHECK: bool>(
        self,
    ) -> Result<u64, NumberError<'a, WIRE>> {
        const { assert!(!SIGNED || MAX <= i64::MAX as u64) };
        let (entries, value) = self.open();
        let (digits, negative) = if SIGNED {
            match value {
                [b'-', rest @ ..] => (rest, true),
                [b'+', rest @ ..] => (rest, false),
                _ => (value, false),
            }
        } else {
            (value, false)
        };
        let (parsed, tail, left) = text::query::<MAX, SIGNED, P>(digits);
        let mut len = value.len() - left;
        let cause = match parsed {
            Ok(number) => {
                entries.rest = tail;
                if CHECK || !WIRE {
                    Entry::<WIRE>::span(offset(entries.origin, value), len)
                        .map_err(NumberError::Span)?;
                }
                return if SIGNED && negative {
                    Ok(number.wrapping_neg())
                } else if SIGNED && number > MAX {
                    Err(NumberError::Positive)
                } else {
                    Ok(number)
                };
            }
            Err(cause) => cause,
        };
        entries.rest = if matches!(cause, IntError::InvalidByte | IntError::Overflow) {
            let (end, rest) = entries.policy.split(tail, offset(entries.origin, tail));
            len += end.len();
            rest
        } else {
            tail
        };
        let Some(field) = value.get(..len) else {
            return Err(NumberError::Span(span::Error::Bounds {
                start: offset(entries.origin, value),
                len,
            }));
        };
        let entry = Entry {
            bytes: field,
            origin: entries.origin,
        };
        if CHECK || !WIRE || len == 0 {
            entry.try_span().map_err(NumberError::Span)?;
        }
        Err(NumberError::Integer(entry, cause))
    }
}
