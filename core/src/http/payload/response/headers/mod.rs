//! Admitted application response headers and their emission contract.

pub mod list;

use std::marker::PhantomData;

use crate::http::{
    field::{
        self,
        metadata::{hpack::huffman::source::Shorter, section::ListSize},
    },
    payload::compress::dynamic,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Managed,
    Syntax(field::Error),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Application {}

/// Immutable fields paired with their exact name/value line encoding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Group<'a, Scope = Application> {
    entries: &'a [field::Entry<'a, Scope>],
    wire: &'a [u8],
    encodings: usize,
}

/// The first byte where a field sequence and its wire encoding differ.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mismatch {
    pub offset: usize,
    pub expected: Option<u8>,
    pub actual: Option<u8>,
}

struct Cursor<'a> {
    wire: &'a [u8],
    offset: usize,
}

impl<'a, Scope: Copy> Group<'a, Scope> {
    pub const fn try_new(
        entries: &'a [field::Entry<'a, Scope>],
        wire: &'a [u8],
    ) -> Result<Self, Mismatch> {
        let mut cursor = Cursor { wire, offset: 0 };
        let mut index = 0;
        let mut count = 0;
        while index < entries.len() {
            let entry = entries[index];
            let name = entry.name();
            let parts = [name, b": ", entry.value().get(), b"\r\n"];
            let mut part = 0;
            while part < parts.len() {
                if let Err(error) = cursor.check(parts[part]) {
                    return Err(error);
                }
                part += 1;
            }
            count += Self::is_encoding(name) as usize;
            index += 1;
        }
        if let Some((&actual, _)) = cursor.wire.split_first() {
            return Err(Mismatch {
                offset: cursor.offset,
                expected: None,
                actual: Some(actual),
            });
        }
        Ok(Self {
            entries,
            wire,
            encodings: count,
        })
    }

    pub const fn entries(&self) -> &'a [field::Entry<'a, Scope>] {
        self.entries
    }

    pub const fn wire(&self) -> &'a [u8] {
        self.wire
    }

    pub const fn encodings(&self) -> usize {
        self.encodings
    }

    pub const fn is_encoding(name: &[u8]) -> bool {
        matches!(name, b"content-encoding")
    }

    pub const fn section_size(&self) -> Option<usize> {
        let extra = dynamic::ENTRY_OVERHEAD - b": \r\n".len();
        let Some(extra) = self.entries.len().checked_mul(extra) else {
            return None;
        };
        self.wire.len().checked_add(extra)
    }
}

impl Cursor<'_> {
    const fn check(&mut self, expected: &[u8]) -> Result<(), Mismatch> {
        let mut index = 0;
        while index < expected.len() {
            let byte = expected[index];
            let (actual, rest) = match self.wire.split_first() {
                Some((&actual, rest)) => (Some(actual), rest),
                None => (None, self.wire),
            };
            if !matches!(actual, Some(actual) if actual == byte) {
                return Err(Mismatch {
                    offset: self.offset,
                    expected: Some(byte),
                    actual,
                });
            }
            self.wire = rest;
            self.offset += 1;
            index += 1;
        }
        Ok(())
    }
}

pub trait Fields: Sized {
    const FIELDS: Group<'static>;
    const HUFFMAN: &'static [Shorter<'static>] = &[];
    type Lines: Sequence<Self>;
}

impl Fields for () {
    const FIELDS: Group<'static> = Group {
        entries: &[],
        wire: &[],
        encodings: 0,
    };
    type Lines = ();
}

impl<'a> Group<'a> {
    pub const fn declared<D: Fields>(_: PhantomData<D>) -> Self {
        <D::Lines as Sequence<D>>::GROUP
    }
}

mod sequence;
pub(in crate::http) use sequence::Sequence;

type LineTypes<D, L, R> = PhantomData<fn() -> (D, L, R)>;

pub struct Line<D, const I: usize, L = (), R = ()>(LineTypes<D, L, R>);

impl<D: Fields, const I: usize, L, R> field::Constant<Application> for Line<D, I, L, R> {
    const ENTRY: field::Entry<'static, Application> = D::FIELDS.entries()[I];
    const HUFFMAN: Option<Shorter<'static>> = if I < D::HUFFMAN.len() {
        Some(D::HUFFMAN[I])
    } else {
        None
    };
}

impl<D: Fields> field::Source<Application> for PhantomData<D> {
    const GROUP: Option<&'static Group<'static>> = Some(&Group::declared(PhantomData::<D>));
    const SECTION_SIZE: Option<usize> = <D::Lines as Sequence<D>>::GROUP.section_size();
    const EXACT_SECTION: Option<ListSize<Self, Application>> =
        ListSize::measured(Self::SECTION_SIZE);

    fn emit<'field, Out: field::Sink<'field, Application>>(
        &'field self,
        out: Out,
    ) -> Result<Out, Out::Error> {
        if const { Group::declared(PhantomData::<D>).entries().is_empty() } {
            Ok(out)
        } else {
            field::Sink::<Application>::declared::<D>(out)
        }
    }
}

impl<Scope: Copy> field::Source<Scope> for Group<'_, Scope> {
    fn emit<'field, Out: field::Sink<'field, Scope>>(
        &'field self,
        mut sink: Out,
    ) -> Result<Out, Out::Error> {
        if sink.try_group(self).is_break() {
            Ok(sink)
        } else {
            field::Source::emit(self.entries, sink)
        }
    }
}
