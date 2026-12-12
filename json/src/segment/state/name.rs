use std::{num::NonZero, slice};

use crate::{
    Error, input,
    segment::{Field, Names, Order},
    source::string::{Checked, Scan, String},
};

pub(in crate::segment) struct Name<'a> {
    matches: Candidates<'a>,
    string: Scan<false>,
}

pub(in crate::segment) struct First {
    base: u8,
    indices: [Option<NonZero<u8>>; 32],
}

impl First {
    pub(in crate::segment) const fn new(fields: &[Field<'_>]) -> Option<Self> {
        let mut indices = [None; 32];
        if fields.len() < 2 || fields.len() > indices.len() {
            return None;
        }
        let Some(&base) = fields[0].name.first() else {
            return None;
        };
        let mut index = 0;
        while index < fields.len() {
            let Some(&byte) = fields[index].name.first() else {
                return None;
            };
            let slot = byte.wrapping_sub(base) as usize;
            if slot >= indices.len() || indices[slot].is_some() {
                return None;
            }
            indices[slot] = NonZero::new((index + 1) as u8);
            index += 1;
        }
        Some(Self { base, indices })
    }

    fn select<'a>(&self, byte: u8, fields: &'a [Field<'a>]) -> &'a [Field<'a>] {
        self.indices
            .get(byte.wrapping_sub(self.base) as usize)
            .copied()
            .flatten()
            .and_then(|index| fields.get(usize::from(index.get()) - 1))
            .map_or(&[][..], slice::from_ref)
    }
}

pub(in crate::segment) fn member<'r>(
    input: &'r [u8],
    at: &mut usize,
    fields: &[Field<'_>],
    first: Option<&First>,
) -> crate::Result<input::Name<'r>> {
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
            let mut matches = Candidates::new(fields);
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
    pub(in crate::segment) fn new(
        schema: &'a Names<[Field<'a>]>,
        next: usize,
        admitted: bool,
    ) -> Self {
        let fields = match schema.order {
            Order::Ordered => schema.fields.get(next).map_or(&[][..], slice::from_ref),
            Order::Unordered => &schema.fields,
        };
        Self {
            matches: Candidates::new(fields),
            string: Scan::new(admitted),
        }
    }

    pub(in crate::segment) fn skip<'b>(
        &mut self,
        chunk: &'b [u8],
        first: Option<&First>,
    ) -> &'b [u8] {
        let plain = self.string.skip(chunk);
        self.matches.consume(plain, first);
        plain
    }

    pub(in crate::segment) fn step(
        &mut self,
        byte: u8,
        first: Option<&First>,
    ) -> crate::Result<bool> {
        if let Some(decoded) = self.string.step(byte)? {
            self.matches.consume(decoded.as_slice(), first);
            Ok(false)
        } else {
            Ok(true)
        }
    }

    pub(in crate::segment) fn selected(&self) -> Option<&'a Field<'a>> {
        self.matches.selected()
    }
}

struct Candidates<'a> {
    fields: &'a [Field<'a>],
    matched: usize,
}

impl<'a> Candidates<'a> {
    fn new(fields: &'a [Field<'a>]) -> Self {
        Self { fields, matched: 0 }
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
                    self.fields = if at == 0
                        && let Some(first) = first
                    {
                        first.select(*byte, fields)
                    } else {
                        let start = fields.partition_point(|field| field.name.get(at) < Some(byte));
                        let tail = &fields[start..];
                        let count = tail.partition_point(|field| field.name.get(at) == Some(byte));
                        &tail[..count]
                    };
                    self.matched += 1;
                    bytes = rest;
                }
            }
        }
    }
}
