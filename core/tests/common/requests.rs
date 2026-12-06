use std::{convert::Infallible, ops::Range};

use sark_core::{
    body::admit::{self, Length, Retention},
    request::{self, BindError, frame::proof},
    route,
    route::field::query,
};
use sark_http::{
    field::{head::Qualities, metadata::map::record},
    method::Method,
    request::{Discard, Error, Fields, Form, Layout, Prefix, Source, Target, span},
};

pub const WIRE: &[u8] = b"POST /items HTTP/1.1\r\n\r\nbody";
pub const HEAD_LEN: usize = WIRE.len() - 4;

pub const RAW: &[u8] = b"..a=1&&flag&n=x=y&=empty&tail=&bare&..";
pub const QUERIES: &[(usize, usize)] = &[(30, 5), (35, 6), (36, 6)];

pub const HEAD: &[u8] = b"GET / HTTP/1.1\r\nx-token: hi\r\n\r\n";

pub const ORIGIN_AUTHORITY: &[u8] = b"origin.example:443";
pub const GUARD_PATHS: [(Method, Form, &[u8]); 2] = [
    (Method::OPTIONS, Form::Asterisk, b"*"),
    (Method::CONNECT, Form::Extended, b"/tunnel"),
];

pub const FIELDS: &[[(&[u8], Range<usize>); 2]] = &[
    [(b"a", 2..3), (b"1", 4..5)],
    [(b"flag", 7..11), (b"", 11..11)],
    [(b"n", 12..13), (b"x=y", 14..17)],
    [(b"", 18..18), (b"empty", 19..24)],
    [(b"tail", 25..29), (b"", 30..30)],
    [(b"bare", 31..35), (b"", 35..35)],
];

pub struct Schema;

impl Fields for Schema {
    type Header = Discard;
    type RawHeaders = ();
    type Error = Infallible;

    fn prefix(_: &[u8]) -> Prefix<Self::Header> {
        Prefix::Miss(0)
    }

    fn slice(_: &[u8]) -> Option<Self::Header> {
        None
    }

    fn span(_: record::Span<'_>) -> Option<Self::Header> {
        None
    }

    fn set(
        _: &mut (),
        slot: Self::Header,
        _: &[u8],
        _: span::Span,
        _: Option<Qualities>,
    ) -> Result<(), Infallible> {
        match slot {}
    }
}

impl route::Schema for Schema {
    type Query = query::Discard;
    type RawParams = ();
    type Body = ();
    type Frame = proof::Maybe;
    type Head = request::Wire;
    type View<'req, 'd, O: Source + 'req, B>
        = ()
    where
        'd: 'req;
}

#[derive(Debug)]
pub enum Build {
    Span(span::Error),
    Target(Error),
    Head(BindError),
}

impl Schema {
    pub fn try_layout() -> Result<Layout, Build> {
        let span = span::Span::checked(5, 6).map_err(Build::Span)?;
        let target = Target::from_span(Form::Path, span).map_err(Build::Target)?;
        Ok(Layout::new(target, None, Some(span)))
    }

    pub fn try_parse(
        bytes: &[u8],
    ) -> Result<request::raw::Parsed<request::raw::Head<&[u8]>, Self>, Build> {
        let span = span::Span::checked(0, bytes.len()).map_err(Build::Span)?;
        let target = Target::from_span(Form::Path, span).map_err(Build::Target)?;
        let head = request::raw::Head::bind(bytes, Layout::new(target, None, Some(span)))
            .map_err(Build::Head)?;
        // SAFETY: this schema has no raw fields to associate with another head.
        Ok(unsafe { request::raw::Parsed::new(head, (), ()) })
    }
}

pub trait Plan {
    fn plan(self, len: usize) -> admit::Plan;
}

impl Plan for Retention {
    fn plan(self, len: usize) -> admit::Plan {
        admit::Plan::new(self, len, Length::Known(len))
    }
}
