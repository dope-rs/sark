//! Response-head semantics and owner-free wire parts.

mod admitted;
mod coding;
mod fields;
mod parts;

pub use admitted::Admitted;
pub use coding::Coding;
pub use parts::Parts;

use core::convert::Infallible;

use o3::buffer::{
    self,
    resident::staging::{self, reserve},
    write,
};

use crate::h1::head::{Limit, ParseError, field, state};
use crate::payload::response::{Method, headers::list};

pub(in crate::h1) fn collect<'a>(
    mut source: &'a [u8],
    request: Method,
    fields: &mut list::List<'_>,
) -> Result<Option<(Parts, &'a [u8])>, ParseError<list::Error>> {
    let mut parser = state::State::<Parts>::new(request, Limit::RESPONSE);
    while let Some(field) = parser.read(&mut source)? {
        fields.try_entry(field).map_err(ParseError::Sink)?;
    }
    Ok(parser.parts().map(|parts| (parts, source)))
}

pub struct State<S> {
    source: S,
    inner: state::State<Parts>,
}

pub struct Cursor(state::State<Parts>);

type Field<'a> = (&'a [u8], &'a [u8]);

impl Cursor {
    pub const fn new(request: Method, limit: Limit) -> Self {
        Self(state::State::new(request, limit))
    }

    pub fn read_from<'a, E>(
        &mut self,
        mut source: &'a [u8],
    ) -> Result<Option<Field<'a>>, ParseError<E>> {
        Ok(self
            .0
            .read(&mut source)?
            .map(|field| (field.name(), field.value())))
    }

    pub fn parts(&self) -> Option<Parts> {
        self.0.parts()
    }

    pub fn scan_from(
        mut self,
        source: &[u8],
    ) -> Result<(Self, Option<Parts>), ParseError<Infallible>> {
        let parts = self.0.scan(source)?;
        Ok((self, parts))
    }
}

pub struct Progress<'a> {
    source: &'a [u8],
    inner: &'a mut state::State<Parts>,
}

impl<S> State<S> {
    pub fn new(source: S, request: Method, limit: Limit) -> Self {
        Self {
            source,
            inner: state::State::new(request, limit),
        }
    }

    pub fn into_inner(self) -> S {
        self.source
    }
}

impl<S: buffer::raw::Source> State<S> {
    pub fn scan(&mut self) -> Result<Option<Parts>, ParseError<Infallible>> {
        self.inner.scan(self.source.as_ref())
    }

    pub fn source(&self) -> &S {
        &self.source
    }

    pub fn progress(&mut self) -> Progress<'_> {
        Progress {
            source: self.source.as_ref(),
            inner: &mut self.inner,
        }
    }
}

impl<'a> Progress<'a> {
    pub fn read<E>(&mut self) -> Result<Option<field::Entry<'a>>, ParseError<E>> {
        self.inner.read(&mut self.source)
    }

    pub fn parts(&self) -> Option<Parts> {
        self.inner.parts()
    }
}

impl<S: buffer::raw::Source> AsRef<[u8]> for State<S> {
    fn as_ref(&self) -> &[u8] {
        self.source.as_ref()
    }
}

impl<S: buffer::raw::Source + write::Sink> State<S> {
    pub fn try_extend(&mut self, bytes: &[u8]) -> Result<(), S::Error> {
        self.source.write_slice(bytes)
    }
}

impl<P> State<staging::Buf<'_, P>> {
    pub fn try_reserve(&mut self, target: usize) -> Result<(), reserve::Error> {
        self.source.try_reserve(target)
    }

    pub fn try_grow(&mut self) -> Result<(), reserve::Error> {
        self.source.try_grow()
    }
}

const _: () = assert!(core::mem::size_of::<State<()>>() <= 104);
