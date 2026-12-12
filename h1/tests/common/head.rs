use o3::buffer::bytes::window::Snapshot;
use std::{cell::Cell, convert::Infallible};

use dope_test::harness::observe::VecCellExt as _;
use sark_core::{
    body,
    request::{Projection, Wire, frame::proof},
    route::{self, field::query},
};
use sark_h1::wire::{head::Header, recv::BODY_CAPACITY};
use sark_http::field::head::{Flags, Qualities};
use sark_http::h1::{
    field::Cursor,
    head::{self, request::Fields},
};
use sark_http::request::{self, Prefix, Slot, Source, Tag};
use sark_http::{
    field::metadata::{map::record, section::storage},
    h1::head::line,
    request::span::Span,
};
use sark_ws::upgrade;

thread_local! {
    pub static SETS: Cell<Vec<Vec<u8>>> = const { Cell::new(Vec::new()) };
}

pub struct Request<const START: usize = 0>;

#[derive(Clone, Copy, Default)]
pub struct Admission {
    pub fields: usize,
    pub other: Option<Span>,
}

impl head::Admission for Admission {
    type Error = Infallible;
    const MAX_BYTES: usize = 16 * 1024;

    fn field(&mut self, name: &[u8], _: &[u8], span: Span) -> Result<(), Infallible> {
        self.fields += 1;
        if name.eq_ignore_ascii_case(b"x-other") {
            self.other = Some(span);
        }
        Ok(())
    }
}

pub const PREFIX_HOST: &[u8] = b"HoSt: local\r\n\r\n";
pub const PREFIX_LENGTH: &[u8] = b"Content-Length: invalid\r\n\r\n";
pub const OWNED: &[u8] =
    b"POST / HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\nX-Count: once\r\n\r\n";
pub const CSV_FIELD: &[u8] =
    b"GET / HTTP/1.1\r\nHost: local\r\nAccept-Encoding: \t,gzip, \t\r\n\r\n";
pub const INVALID_UPGRADES: [(&[u8], upgrade::Error); 3] = [
    (
        b"GET / HTTP/1.1\r\nHost: local\r\nSec-WebSocket-Key: invalid\r\n",
        upgrade::Error::Key(upgrade::KeyError::Length { actual: 7 }),
    ),
    (
        b"GET / HTTP/1.1\r\nHost: local\r\nSec-WebSocket-Key: invalid\r\nBroken header\r\n\r\n",
        upgrade::Error::Key(upgrade::KeyError::Length { actual: 7 }),
    ),
    (CSV_FIELD, upgrade::Error::Connection),
];
pub const TRANSFER_CODINGS: &[(&[u8], bool)] = &[
    (b"chunked", true),
    (b"\tChUnKeD \t", true),
    (b"gzip, chunked", false),
    (b"identity, chunked", false),
    (b"custom; level=\"one,two\", chunked", false),
    (b"gzip\r\nTransfer-Encoding: chunked", false),
];

impl Request {
    pub fn capture<A>(
        source: line::Request<Snapshot<BODY_CAPACITY>>,
        cursor: Cursor,
        permit: A,
        canon: Fields,
        flags: Flags,
    ) -> Header<Self, Wire, line::Parts, A> {
        Header {
            source,
            cursor,
            admission: permit,
            canonical: canon,
            flags,
            raw: Default::default(),
            token: (),
            params: (),
        }
    }

    pub fn field_block(len: usize) -> Vec<u8> {
        let mut wire = b"Host: local\r\n".to_vec();
        while len - wire.len() > 2 {
            let value = (len - wire.len() - 10).min(1024);
            wire.extend_from_slice(b"x-pad:");
            wire.resize(wire.len() + value, b'x');
            wire.extend_from_slice(b"\r\n");
        }
        wire.extend_from_slice(b"\r\n");
        wire
    }

    pub const PREFIX: &[u8] = b"GET / HTTP/1.1\r\nHost: local\r\n";
    pub const LONG_FIELDS: [&[u8]; 2] = [b"X-Other: ", b"Connection: "];
    pub const TRANSFER_PREFIX: &[u8] = b"POST / HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: ";

    pub fn transfer(coding: &[u8]) -> Vec<u8> {
        let mut input = Self::TRANSFER_PREFIX.to_vec();
        input.extend_from_slice(coding);
        input.extend_from_slice(b"\r\n\r\n");
        input
    }

    pub fn long(width: usize, field: &[u8]) -> Vec<u8> {
        let mut input = Self::PREFIX.to_vec();
        input.extend_from_slice(field);
        input.resize(input.len() + width - field.len(), b'a');
        input.extend_from_slice(b"\r\n\r\n");
        input
    }

    pub fn bounded(limit: usize, extra: usize) -> Vec<u8> {
        let mut input = b"GET / HTTP/1.1\r\n".to_vec();
        input.extend(Self::field_block(limit + extra - input.len()));
        input.resize(input.len() + 128 * 1024, 0xa5);
        input
    }

    pub fn upgrade(extra: bool) -> Vec<u8> {
        let mut input = Self::PREFIX.to_vec();
        for _ in 1..128 {
            input.extend_from_slice(b"X-Other: valid\r\n");
        }
        if extra {
            input.extend_from_slice(b"Sec-WebSocket-Key: invalid\r\n");
        }
        input.extend_from_slice(b"\r\n");
        input
    }
}

#[derive(Clone, Copy)]
pub struct Field;

const FIELD: storage::Slot = storage::Slot::exact::<0>();

impl Slot for Field {
    fn into_tag(self) -> storage::Slot {
        FIELD
    }
    fn from_tag(tag: storage::Slot) -> Result<Self, Tag> {
        if tag == FIELD {
            Ok(Self)
        } else {
            Err(Tag::new(tag.get() as u16))
        }
    }
}

impl<const START: usize> request::Fields for Request<START> {
    type Header = Field;
    type RawHeaders = ();
    type Error = Infallible;

    fn prefix(input: &[u8]) -> Prefix<Field> {
        if input
            .get(..16)
            .is_some_and(|name| name.eq_ignore_ascii_case(b"accept-encoding:"))
        {
            return Prefix::User(Field, 15);
        }
        match input.get(..8) {
            Some(name)
                if name.eq_ignore_ascii_case(b"x-count:")
                    || name.eq_ignore_ascii_case(b"upgrade:") =>
            {
                Prefix::User(Field, 7)
            }
            Some(_) => Prefix::Miss(START),
            None => Prefix::Short,
        }
    }

    fn slice(name: &[u8]) -> Option<Field> {
        (name.eq_ignore_ascii_case(b"x-count")
            || name.eq_ignore_ascii_case(b"upgrade")
            || name.eq_ignore_ascii_case(b"accept-encoding"))
        .then_some(Field)
    }

    fn span(name: record::Span<'_>) -> Option<Field> {
        (name.is_equal(b"x-count")
            || name.is_equal(b"upgrade")
            || name.is_equal(b"accept-encoding"))
        .then_some(Field)
    }

    fn set(
        _: &mut (),
        _: Field,
        value: &[u8],
        _: Span,
        _: Option<Qualities>,
    ) -> Result<(), Infallible> {
        SETS.with(|values| values.push(value.to_vec()));
        Ok(())
    }
}

impl<const START: usize> route::Schema for Request<START> {
    type Query = query::Discard;
    type RawParams = ();
    type Body = ();
    type Frame = proof::Maybe;
    type Head = Wire;
    type View<'req, 'd, O: Source + 'req, B>
        = usize
    where
        'd: 'req;
}

impl<'d, 'value, Ranges: Copy + 'd, const START: usize>
    route::Project<'d, &'value mut body::Len, Ranges> for Request<START>
{
    type Error<'body> = Infallible;

    fn reject<'body>(error: Infallible) -> route::Reject {
        match error {}
    }

    fn try_view<'req, 'body: 'req, O: Source + 'req>(
        _: &'req <Self::Head as Projection<Self>>::Data<O>,
        body: &'value mut body::Len,
    ) -> Result<usize, Infallible>
    where
        'd: 'body,
        &'value mut body::Len: 'body,
    {
        Ok(body.len())
    }
}
