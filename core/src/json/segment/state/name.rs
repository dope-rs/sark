use std::{num::NonZero, slice};

use crate::json::{
    Error, Result, input,
    segment::{Field, Names, Order},
    source::string::{Checked, Scan, String},
};

pub(in crate::json::segment) struct Name<'a> {
    matches: Candidates<'a>,
    string: Scan<false>,
}

pub(in crate::json::segment) struct First {
    base: u8,
    indices: [Option<NonZero<u8>>; 32],
}

impl First {
    pub(in crate::json::segment) const fn new(fields: &[Field<'_>]) -> Option<Self> {
        let mut indices = [None; 32];
        let Some((head, mut rest)) = fields.split_first() else {
            return None;
        };
        if rest.is_empty() || rest.len() >= indices.len() {
            return None;
        }
        let Some(&base) = head.name.first() else {
            return None;
        };
        indices[0] = Some(NonZero::<u8>::MIN);
        let mut prev = base;
        let mut index = 1;
        while let Some((field, tail)) = rest.split_first() {
            let Some(&byte) = field.name.first() else {
                return None;
            };
            let slot = byte.wrapping_sub(base) as usize;
            if byte <= prev || slot >= indices.len() {
                return None;
            }
            index += 1;
            indices[slot] = NonZero::new(index);
            prev = byte;
            rest = tail;
        }
        Some(Self { base, indices })
    }

    fn select<'a>(
        &self,
        byte: u8,
        fields: &'a [Field<'a>],
        base: usize,
    ) -> Option<(&'a [Field<'a>], usize)> {
        let absolute = self
            .indices
            .get(byte.wrapping_sub(self.base) as usize)
            .copied()
            .flatten()
            .and_then(|index| usize::from(index.get()).checked_sub(1))?;
        let relative = absolute.checked_sub(base)?;
        Some((slice::from_ref(fields.get(relative)?), absolute))
    }
}

pub(in crate::json::segment) fn member<'r>(
    input: &'r [u8],
    at: &mut usize,
    fields: &[Field<'_>],
    first: Option<&First>,
) -> Result<input::Name<'r>> {
    let Some([b'"', body @ ..]) = input.get(*at..) else {
        return Err(Error::Invalid);
    };
    let mut tail = body;
    let mut string = String::<Checked>::new();
    let key = 'key: loop {
        let offset = body.len() - tail.len() + string.skip(tail).len();
        let Some((prefix, [byte, rest @ ..])) = body.split_at_checked(offset) else {
            return Err(Error::Invalid);
        };
        tail = rest;
        if string.step(*byte)?.is_none() {
            break input::Name::Plain(prefix);
        }
        if *byte == b'\\' {
            let mut matches = Candidates::new(fields, 0);
            matches.consume(prefix, first);
            loop {
                let (plain, slow) = string.split(tail);
                matches.consume(plain, first);
                let Some((&byte, rest)) = slow.split_first() else {
                    return Err(Error::Invalid);
                };
                tail = rest;
                let Some(decoded) = string.step(byte)? else {
                    break 'key input::Name::Field(matches.selected().map(|field| field.index));
                };
                matches.consume(decoded.as_slice(), first);
            }
        }
    };
    *at = input.len() - tail.len();
    Ok(key)
}

impl<'a> Name<'a> {
    pub(in crate::json::segment) fn new(
        schema: &'a Names<[Field<'a>]>,
        next: usize,
        admitted: bool,
    ) -> Self {
        let (fields, base) = match schema.order {
            Order::Ordered => (
                schema.fields.get(next).map_or(&[][..], slice::from_ref),
                next,
            ),
            Order::Unordered => (&schema.fields, 0),
        };
        Self {
            matches: Candidates::new(fields, base),
            string: Scan::new(admitted),
        }
    }

    pub(in crate::json::segment) fn skip<'b>(
        &mut self,
        chunk: &'b [u8],
        first: Option<&First>,
    ) -> &'b [u8] {
        let plain = self.string.skip(chunk);
        self.matches.consume(plain, first);
        plain
    }

    pub(in crate::json::segment) fn step(
        &mut self,
        byte: u8,
        first: Option<&First>,
    ) -> Result<bool> {
        if let Some(decoded) = self.string.step(byte)? {
            self.matches.consume(decoded.as_slice(), first);
            Ok(false)
        } else {
            Ok(true)
        }
    }

    pub(in crate::json::segment) fn selected(&self) -> Option<&'a Field<'a>> {
        self.matches.selected()
    }
}

struct Candidates<'a> {
    fields: &'a [Field<'a>],
    base: usize,
    matched: usize,
}

impl<'a> Candidates<'a> {
    fn new(fields: &'a [Field<'a>], base: usize) -> Self {
        Self {
            fields,
            base,
            matched: 0,
        }
    }

    fn selected(&self) -> Option<&'a Field<'a>> {
        self.fields
            .first()
            .filter(|field| field.name.len() == self.matched)
    }

    fn consume(&mut self, mut bytes: &[u8], first: Option<&First>) {
        while let Some((byte, rest)) = bytes.split_first() {
            match self.fields {
                [] => return,
                [field] => {
                    if field.name[self.matched..].starts_with(bytes) {
                        self.matched += bytes.len();
                    } else {
                        self.fields = &[];
                    }
                    return;
                }
                fields => {
                    let at = self.matched;
                    self.fields = match first {
                        Some(first) if at == 0 => match first.select(*byte, fields, self.base) {
                            Some((selected, absolute)) => {
                                self.base = absolute;
                                selected
                            }
                            None => &[],
                        },
                        _ => {
                            let start =
                                fields.partition_point(|field| field.name.get(at) < Some(byte));
                            let tail = &fields[start..];
                            let count =
                                tail.partition_point(|field| field.name.get(at) == Some(byte));
                            self.base += start;
                            &tail[..count]
                        }
                    };
                    self.matched += 1;
                    bytes = rest;
                }
            }
        }
    }
}
