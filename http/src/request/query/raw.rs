use crate::{
    field::text::{self, IntError},
    request::query::{Entries, Entry, NumberError, Syntax, offset},
};

const WHOLE: usize = usize::MAX;

pub struct Field<'s, 'a, const WIRE: bool, P, const MATCHED: bool = false> {
    entries: &'s mut Entries<'a, WIRE, P>,
    name: usize,
}

impl<'s, 'a, const WIRE: bool, P: Syntax> Field<'s, 'a, WIRE, P> {
    pub(super) fn checked(entries: &'s mut Entries<'a, WIRE, P>, name: usize) -> Self {
        let name = name.min(entries.rest.len());
        Self { entries, name }
    }

    pub(super) fn whole(entries: &'s mut Entries<'a, WIRE, P>) -> Self {
        Self {
            entries,
            name: WHOLE,
        }
    }

    /// # Safety
    /// If `VALID`, `name` is the matched, const-admitted name length in `entries.rest`.
    /// `value` is the offset after that name and its optional `=` in the same bytes.
    pub unsafe fn matched<const VALID: bool>(
        entries: &'s mut Entries<'a, WIRE, P>,
        name: usize,
        value: usize,
    ) -> Field<'s, 'a, WIRE, P, VALID> {
        let name = if const { VALID && P::MATCHED_NAME } {
            value
        } else {
            name.min(entries.rest.len())
        };
        Field { entries, name }
    }
}

impl<'s, 'a, const WIRE: bool, P: Syntax, const MATCHED: bool> Field<'s, 'a, WIRE, P, MATCHED> {
    /// The request offset of this field's name.
    pub fn start(&self) -> usize {
        offset(self.entries.origin, self.entries.rest)
    }

    /// The entries and the bytes from this field's value to the end of the query.
    fn open(self) -> (&'s mut Entries<'a, WIRE, P>, &'a [u8]) {
        let Self { entries, name } = self;
        let bytes = entries.rest;
        let value = if const { MATCHED && P::MATCHED_NAME } {
            // SAFETY: the match admitted the value start against the borrowed bytes.
            unsafe { bytes.get_unchecked(name..) }
        } else if name == WHOLE {
            bytes
        } else if !entries
            .policy
            .is_name(bytes, name, offset(entries.origin, bytes))
        {
            entries.rest = &bytes[bytes.len()..];
            entries.rest
        } else {
            // SAFETY: the constructor admitted `name` against the borrowed bytes.
            let suffix = unsafe { bytes.get_unchecked(name..) };
            suffix.strip_prefix(b"=").unwrap_or(suffix)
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
        let (parsed, tail, used) = text::query::<MAX, SIGNED, P>(digits);
        let mut len = value.len() - digits.len() + used;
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
        let field = value.get(..len).unwrap_or(value);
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
