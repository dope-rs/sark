use crate::http::{
    field::{
        Origin, head,
        metadata::{
            block, is_equal,
            map::record::{self, Match, Span},
        },
    },
    method::Known,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in super::super) enum Token {
    Plain,
    Method(Known),
    Http,
    Https,
}

const _: () = assert!(size_of::<Token>() == 1);

/// Immutable entries with admitted values and cached name classes.
pub struct Table<'a, const N: usize, const ONE_BASED: bool> {
    entries: [(&'a [u8], &'a [u8]); N],
    classes: [(block::Name, Token); N],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error {
    pub index: usize,
}

/// One bounds-checked entry retaining its table and source bytes.
#[derive(Clone, Copy)]
pub struct Entry<'table, 'data> {
    bytes: &'table (&'data [u8], &'data [u8]),
    proof: block::Name,
    token: Token,
}

#[derive(Clone, Copy)]
pub struct Group<'a, const RUNS: usize> {
    name: &'a [u8],
    runs: [(usize, &'a [&'a [u8]]); RUNS],
}

impl<const RUNS: usize> Group<'_, RUNS> {
    pub const fn name(&self) -> &[u8] {
        self.name
    }

    pub const fn first(&self) -> usize {
        self.runs[0].0
    }

    pub fn exact(&self, value: &[u8]) -> Option<usize> {
        for &(start, rows) in &self.runs {
            if let Some(offset) = rows.iter().position(|entry| *entry == value) {
                return Some(start + offset);
            }
        }
        None
    }
}

impl<'a, const N: usize, const ONE_BASED: bool> Table<'a, N, ONE_BASED> {
    pub const fn try_new<const G: usize, const R: usize>(
        fields: &[(&'a [u8], &'a [&'a [u8]])],
    ) -> Result<(Self, [Group<'a, R>; G]), Error> {
        let mut entries: [(&[u8], &[u8]); N] = [(&[], &[]); N];
        let mut classes = [(block::Name::REGULAR, Token::Plain); N];
        let mut groups = [Group {
            name: &[],
            runs: [(0, &[]); R],
        }; G];
        let mut count = 0;
        let mut row = 0;
        let mut fields = fields;
        while let Some((&(name, values), tail)) = fields.split_first() {
            let mut group = 0;
            while group < count && !is_equal(groups[group].name, name) {
                group += 1;
            }
            if group == G || values.is_empty() {
                return Err(Error { index: row });
            }
            if group == count {
                groups[group].name = name;
                count += 1;
            }
            let mut run = 0;
            while run < R && !groups[group].runs[run].1.is_empty() {
                run += 1;
            }
            if run == R {
                return Err(Error { index: row });
            }
            groups[group].runs[run] = (row + ONE_BASED as usize, values);
            let class = block::Name::classify(name);
            let mut values = values;
            while let Some((&value, next)) = values.split_first() {
                let mut scan = block::Value::new();
                let mut bytes = value;
                while let Some((&byte, rest)) = bytes.split_first() {
                    scan.push(byte);
                    bytes = rest;
                }
                if row == N || !scan.is_valid() {
                    return Err(Error { index: row });
                }
                entries[row] = (name, value);
                let token = match class.head() {
                    head::Name::Method => match Known::from_bytes(value) {
                        Some(method) => Token::Method(method),
                        None => Token::Plain,
                    },
                    head::Name::Scheme if is_equal(value, b"http") => Token::Http,
                    head::Name::Scheme if is_equal(value, b"https") => Token::Https,
                    _ => Token::Plain,
                };
                classes[row] = (class, token);
                row += 1;
                values = next;
            }
            fields = tail;
        }
        if count != G || row != N {
            return Err(Error { index: row });
        }
        Ok((Self { entries, classes }, groups))
    }

    pub const fn end(&self) -> usize {
        N + ONE_BASED as usize
    }

    pub const fn max_bytes(&self) -> usize {
        let mut rows = self.entries.as_slice();
        let mut max = 0;
        while let Some((&(name, value), rest)) = rows.split_first() {
            let size = name.len() + value.len();
            if size > max {
                max = size;
            }
            rows = rest;
        }
        max
    }

    pub const fn declared<F: Origin>(&self) -> Option<Option<Match<usize, usize>>> {
        let Some(field) = F::FIELD else { return None };
        Some(self.find(field.as_record()))
    }

    pub const fn find(&self, field: record::Entry<'_>) -> Option<Match<usize, usize>> {
        let mut found = None;
        let mut row = 0;
        while row < N {
            let (name, value) = self.entries[row];
            if is_equal(name, field.name) {
                let index = row + ONE_BASED as usize;
                let first = match found {
                    Some(Match { name, .. }) => name,
                    None => index,
                };
                if is_equal(value, field.value) {
                    return Some(Match {
                        name: first,
                        exact: Some(index),
                    });
                }
                found = Some(Match {
                    name: first,
                    exact: None,
                });
            }
            row += 1;
        }
        found
    }

    pub fn get(&self, index: usize) -> Option<Entry<'_, 'a>> {
        let index = index.checked_sub(ONE_BASED as usize)?;
        let bytes = self.entries.get(index)?;
        let (proof, token) = self.classes[index];
        Some(Entry {
            bytes,
            proof,
            token,
        })
    }
}

impl<'a> Entry<'_, 'a> {
    pub const fn name(self) -> block::Named<'a> {
        block::Named::from_scanned(Span::from_slice(self.bytes.0), self.proof)
    }

    pub const fn value(self) -> &'a [u8] {
        self.bytes.1
    }

    pub const fn valued(self) -> block::Valued<'a> {
        block::Valued {
            span: Span::from_slice(self.bytes.1),
            validation: block::Validation::Valid,
            token: self.token,
        }
    }

    pub(in super::super) const fn field(self) -> (block::Named<'a>, block::Valued<'a>) {
        let mut value = self.valued();
        value.validation = self.validation();
        (self.name(), value)
    }

    pub const fn validation(self) -> block::Validation {
        if self.proof.is_forbidden() {
            block::Validation::Malformed
        } else {
            block::Validation::Valid
        }
    }
}

const _: () = assert!(core::mem::size_of::<Entry<'_, '_>>() == 2 * core::mem::size_of::<usize>());
