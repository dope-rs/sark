//! HTTP/1 head syntax, framing, and admission.

use core::mem;

use crate::{
    h1::{
        field::{self, syntax},
        framing, switch, target,
    },
    payload::response::status,
    request::span,
};

mod limit;
pub mod line;
pub mod request;
pub mod response;
mod state;
mod tail;

pub use limit::Limit;

pub const MAX_BYTES: usize = 64 * 1024;

pub trait Admission: Default {
    type Input<'a>;
    type Admitted: Copy;
    type Error;

    const MAX_BYTES: usize = crate::h1::head::MAX_BYTES;
    const FIELDS: bool = true;

    fn field(&mut self, _: &[u8], _: &[u8], _: span::Span) -> Result<(), Self::Error> {
        Ok(())
    }

    fn finish<'a>(
        self,
        request: Self::Input<'a>,
        fields: &request::Fields,
        body: framing::RequestBody,
    ) -> Result<Self::Admitted, Self::Error>;
}

impl Admission for () {
    type Input<'a> = ();
    type Admitted = ();
    type Error = core::convert::Infallible;

    const FIELDS: bool = false;

    fn finish<'a>(
        self,
        _: Self::Input<'a>,
        _: &request::Fields,
        _: framing::RequestBody,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
}

#[derive(Debug)]
pub enum Error<E, A> {
    Storage(o3::buffer::storage::AllocError),
    Syntax(syntax::Error),
    Name { offset: usize, actual: u8 },
    Value { offset: usize, actual: u8 },
    Point { base: usize, relative: usize, available: usize },
    Ending { start: usize, available: usize },
    Limit { observed: usize, limit: usize },
    Field {
        start: usize,
        available: usize,
        cause: crate::field::head::Error,
    },
    Header(E),
    Admission(A),
    Span(crate::request::Error),
    Offset { base: usize, relative: usize, suffix: usize, available: usize },
    Fields { actual: usize, limit: usize },
    Length { len: usize },
    Target(Semantic),
    Method(Semantic),
    Layout(target::Error),
    UnsupportedTransferEncoding,
}


/// Returns the new bytes through the first CRLFCRLF after an incomplete head.
pub fn through_end<'a>(retained: &[u8], incoming: &'a [u8]) -> Option<&'a [u8]> {
    const END: &[u8; 4] = b"\r\n\r\n";
    for held in (1..END.len()).rev() {
        if retained.ends_with(&END[..held]) && incoming.starts_with(&END[held..]) {
            return Some(&incoming[..END.len() - held]);
        }
    }
    let mut rest = incoming;
    while let Some(found) = crate::field::scan::Match::find(b'\r', rest) {
        rest = found.suffix();
        if let Some(tail) = rest.strip_prefix(&END[1..]) {
            return Some(&incoming[..incoming.len() - tail.len()]);
        }
    }
    None
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Boundary {
    Invalid,
    TooLarge { actual: usize, limit: usize },
    Span(span::Error),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Semantic {
    Status(status::Error),
    Field(field::Error),
    Host(target::HostError),
    Routing(target::Invalid),
    Authority(target::Error),
    Connection(field::TokenError),
    Upgrade(switch::UpgradeError),
    Admission(framing::RequestError),
    Transition(switch::Error),
    Framing(framing::Error),
}

const _: () = {
    assert!(mem::size_of::<Boundary>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Boundary>>() == mem::size_of::<Boundary>());
    assert!(!mem::needs_drop::<Boundary>());
    assert!(mem::size_of::<Semantic>() == 6 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Semantic>>() == mem::size_of::<Semantic>());
    assert!(!mem::needs_drop::<Semantic>());
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ParseError<E> {
    Boundary(Boundary),
    Field(syntax::Error),
    Semantic(Semantic),
    Sink(E),
}

impl<E> ParseError<E> {
    pub const fn invalid() -> Self {
        Self::Boundary(Boundary::Invalid)
    }

    pub const fn too_large(actual: usize, limit: usize) -> Self {
        Self::Boundary(Boundary::TooLarge { actual, limit })
    }
}

impl<E, A> From<o3::buffer::storage::AllocError> for Error<E, A> {
    fn from(error: o3::buffer::storage::AllocError) -> Self {
        Self::Storage(error)
    }
}

impl<E, A> From<core::convert::Infallible> for Error<E, A> {
    fn from(never: core::convert::Infallible) -> Self {
        match never {}
    }
}
