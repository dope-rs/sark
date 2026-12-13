use std::ops;

use o3::buffer::write::consume;

mod nesting;

pub(crate) use nesting::Nesting;

pub(crate) const MAX_DEPTH: usize = 128;

const _: () = assert!(MAX_DEPTH != 0 && MAX_DEPTH <= u8::MAX as usize);
const _: () = assert!(MAX_DEPTH - 1 <= u128::BITS as usize);

use crate::{
    Error,
    parsing::Depth,
    source::{
        atom::{Atom, ValueKind},
        string::{Checked, String},
    },
};

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Taken {
    Yes,
    No,
}

pub trait Input {
    fn ws(&self, index: &mut usize);
    fn take_byte(&self, index: &mut usize, want: u8) -> Taken;
    fn expect_byte(&self, index: &mut usize, want: u8) -> crate::Result<()>;
    fn finish(&self, index: &mut usize) -> crate::Result<()>;
    fn take_null(&self, index: &mut usize) -> Taken;
    fn skip_value(&self, index: &mut usize) -> crate::Result<()>;
    #[doc(hidden)]
    fn skip_depth(&self, index: &mut usize, depth: Depth) -> crate::Result<()>;

    #[doc(hidden)]
    fn string_span(&self, index: &mut usize) -> crate::Result<StringSpan<'_>>;

    fn parse_u64(&self, index: &mut usize) -> crate::Result<u64>;
    fn parse_i64(&self, index: &mut usize) -> crate::Result<i64>;
    fn parse_bool(&self, index: &mut usize) -> crate::Result<bool>;
}

impl Input for [u8] {
    fn ws(&self, index: &mut usize) {
        *index = ws_at(self, *index);
    }

    fn take_byte(&self, index: &mut usize, want: u8) -> Taken {
        match byte_at(self, *index, want) {
            Some(next) => {
                *index = next;
                Taken::Yes
            }
            None => Taken::No,
        }
    }

    fn expect_byte(&self, index: &mut usize, want: u8) -> crate::Result<()> {
        let next = byte_at(self, *index, want).ok_or(Error::Invalid)?;
        *index = next;
        Ok(())
    }

    fn finish(&self, index: &mut usize) -> crate::Result<()> {
        let next = ws_at(self, *index);
        if next != self.len() {
            return Err(Error::Invalid);
        }
        *index = next;
        Ok(())
    }

    fn take_null(&self, index: &mut usize) -> Taken {
        match index.checked_add(4) {
            Some(end) if self.get(*index..end) == Some(b"null") => {
                *index = end;
                Taken::Yes
            }
            _ => Taken::No,
        }
    }

    fn skip_value(&self, index: &mut usize) -> crate::Result<()> {
        self.skip_depth(index, Depth::ROOT)
    }

    fn skip_depth(&self, index: &mut usize, depth: Depth) -> crate::Result<()> {
        let next = value_with::<true>(self, ws_at(self, *index), None, depth)?;
        *index = next;
        Ok(())
    }

    fn string_span(&self, index: &mut usize) -> crate::Result<StringSpan<'_>> {
        let span = StringSpan::parse(self, *index, None)?;
        *index = span.end + 1;
        Ok(span)
    }

    fn parse_u64(&self, index: &mut usize) -> crate::Result<u64> {
        let first = *self.get(*index).ok_or(Error::Invalid)?;
        if first == b'-' {
            return Err(Error::Invalid);
        }
        let (ValueKind::Unsigned(value), next) = atom_with::<true>(self, *index, first, None)?
        else {
            return Err(Error::Invalid);
        };
        *index = next;
        Ok(value)
    }

    fn parse_i64(&self, index: &mut usize) -> crate::Result<i64> {
        let first = *self.get(*index).ok_or(Error::Invalid)?;
        let (kind, next) = atom_with::<true>(self, *index, first, None)?;
        let value = kind.i64()?;
        *index = next;
        Ok(value)
    }

    fn parse_bool(&self, index: &mut usize) -> crate::Result<bool> {
        let first = *self.get(*index).ok_or(Error::Invalid)?;
        if !matches!(first, b't' | b'f') {
            return Err(Error::Invalid);
        }
        let (kind, next) = atom_with::<false>(self, *index, first, None)?;
        *index = next;
        Ok(matches!(kind, ValueKind::True))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Content<'a>(&'a [u8]);

impl<'a> Content<'a> {
    pub(crate) const fn bytes(self) -> &'a [u8] {
        self.0
    }
}

#[doc(hidden)]
pub struct StringSpan<'a> {
    pub(crate) content: Content<'a>,
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) escaped: bool,
    pub(crate) decoded_len: usize,
}

#[doc(hidden)]
pub enum Name<'a> {
    Plain(&'a [u8]),
    Field(Option<usize>),
}

#[derive(Clone, Copy)]
struct Limit {
    start: usize,
    capacity: usize,
    overhead: usize,
}

impl Limit {
    fn check(self, end: usize) -> crate::Result<()> {
        let len = (end - self.start).saturating_sub(self.overhead);
        consume::Error::check(len, self.capacity).map_err(Error::Token)
    }

    fn after_open(self, rest: &[u8]) -> &[u8] {
        &rest[..rest.len().min(self.capacity + self.overhead)]
    }
}

fn check_limit(limit: Option<Limit>, end: usize) -> crate::Result<()> {
    if let Some(limit) = limit {
        limit.check(end)?;
    }
    Ok(())
}

pub(crate) fn inline_plain<'a>(
    input: &'a [u8],
    index: &mut usize,
    capacity: u8,
) -> crate::Result<Content<'a>> {
    let limit = Limit {
        start: *index,
        capacity: usize::from(capacity),
        overhead: 2,
    };
    let span = StringSpan::parse(input, *index, Some(limit))?;
    if span.escaped {
        return Err(Error::Invalid);
    }
    *index = span.end + 1;
    Ok(span.content)
}

pub(crate) fn inline_depth(
    input: &[u8],
    index: &mut usize,
    capacity: u8,
    depth: Depth,
) -> crate::Result<ops::Range<usize>> {
    let start = ws_at(input, *index);
    let limit = Limit {
        start,
        capacity: usize::from(capacity),
        overhead: 0,
    };
    let end = value_with::<true>(input, start, Some(limit), depth)?;
    *index = end;
    Ok(start..end)
}

pub(crate) fn try_raw(text: &crate::Text<impl crate::Backing>) -> crate::Result<()> {
    let input = text.as_slice();
    let mut end = value_with::<false>(input, ws_at(input, 0), None, Depth::ROOT)?;
    input.finish(&mut end)
}

fn value_with<const UTF8: bool>(
    input: &[u8],
    index: usize,
    limit: Option<Limit>,
    depth: Depth,
) -> crate::Result<usize> {
    let Some((&first, rest)) = input.get(index..).and_then(<[u8]>::split_first) else {
        return Err(Error::Invalid);
    };
    match first {
        b'"' => Ok(StringSpan::scan::<UTF8>(rest, index + 1, limit)?.end + 1),
        b'{' | b'[' => group_after::<UTF8>(rest, index + 1, first, limit, depth),
        _ => Ok(atom_with::<false>(input, index, first, limit)?.1),
    }
}

fn atom_with<const INTEGER: bool>(
    input: &[u8],
    index: usize,
    first: u8,
    limit: Option<Limit>,
) -> crate::Result<(ValueKind, usize)> {
    let mut atom = Atom::new(first, INTEGER)?;
    let mut next = index + 1;
    loop {
        if INTEGER && !matches!(atom, Atom::Number { value: Some(_), .. }) {
            return Err(Error::Invalid);
        }
        check_limit(limit, next)?;
        let Some(&byte) = input.get(next) else { break };
        if is_delimiter(byte) {
            break;
        }
        atom = atom.step(byte)?;
        next += 1;
    }
    Ok((atom.finish()?, next))
}

impl<'a> StringSpan<'a> {
    fn parse(input: &'a [u8], index: usize, limit: Option<Limit>) -> crate::Result<Self> {
        let Some([b'"', rest @ ..]) = input.get(index..) else {
            return Err(Error::Invalid);
        };
        Self::scan::<true>(rest, index + 1, limit)
    }

    fn scan<const UTF8: bool>(
        rest: &'a [u8],
        start: usize,
        limit: Option<Limit>,
    ) -> crate::Result<Self> {
        let body = limit.map_or(rest, |limit| limit.after_open(rest));
        let mut string = String::<Checked<UTF8>, true>::new();
        let mut suffix = body;
        loop {
            let skipped = string.skip(suffix);
            let offset = body.len() - suffix.len() + skipped.len();
            let Some((content, [byte, tail @ ..])) = body.split_at_checked(offset) else {
                break;
            };
            if string.step(*byte)?.is_none() {
                let end = start + offset;
                check_limit(limit, end + 1)?;
                let removed = string.removed();
                return Ok(Self {
                    content: Content(content),
                    start,
                    end,
                    escaped: removed != 0,
                    decoded_len: offset - removed,
                });
            }
            suffix = tail;
        }
        check_limit(limit, start + body.len())?;
        Err(Error::Invalid)
    }
}

fn group_after<const UTF8: bool>(
    rest: &[u8],
    start: usize,
    open: u8,
    limit: Option<Limit>,
    depth: Depth,
) -> crate::Result<usize> {
    check_limit(limit, start)?;
    let mut nesting = Nesting::<UTF8>::start_depth(open, depth)?;
    let body = limit.map_or(rest, |limit| limit.after_open(rest));
    if let Some(consumed) = nesting.finish_in(body)? {
        let end = start + consumed;
        check_limit(limit, end)?;
        return Ok(end);
    }
    check_limit(limit, start + body.len())?;
    Err(Error::Invalid)
}

pub(crate) const fn is_delimiter(byte: u8) -> bool {
    is_whitespace(byte) || matches!(byte, b',' | b'}' | b']')
}

pub(crate) const fn is_whitespace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
}

pub(crate) fn leading(input: &[u8]) -> &[u8] {
    &input[..ws_at(input, 0)]
}

fn ws_at(input: &[u8], index: usize) -> usize {
    let mut next = index;
    while input.get(next).is_some_and(|byte| is_whitespace(*byte)) {
        next += 1;
    }
    next
}

fn byte_at(input: &[u8], index: usize, want: u8) -> Option<usize> {
    if input.get(index) == Some(&want) {
        index.checked_add(1)
    } else {
        None
    }
}

const _: () = assert!(size_of::<Taken>() == size_of::<bool>());
