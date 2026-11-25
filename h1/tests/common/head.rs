use std::{cell::Cell, convert::Infallible};

use dope_test::harness::observe::VecCellExt as _;
use sark_core::{
    body,
    request::{self, frame::proof},
    route::{
        self,
        field::query,
    },
};
use sark_http::{
    field::metadata::{map::record, section::storage},
    h1::{framing::RequestBody, head::line},
    request::span::Span,
};
use sark_h1::wire::head::{Source, Storage};
use sark_http::h1::{
    field::{self, Cursor, End},
    head::{self, Error},
};

pub fn parsed(bytes: &[u8], methods: u8) -> line::Request<'_> {
    line::Request::parse_with(bytes, methods)
        .expect("valid request line")
        .expect("complete request line")
}

pub fn resume<R: route::Schema, A: head::Admission, const N: bool>(
    source: &mut Source,
    cursor: &mut Cursor,
    raw: &mut R::RawHeaders,
    admission: &mut A,
    canonical: &mut head::request::Fields,
    flags: &mut sark_http::field::head::Flags,
    incoming: &[u8],
) -> Result<Option<End>, Error<R::Error, A::Error>> {
    let base = cursor.next();
    let maximum = A::MAX_BYTES.min(head::MAX_BYTES);
    let prefix = &incoming[..incoming.len().min(maximum.saturating_sub(base))];
    let prefix = <request::raw::Wire as Storage<R, line::Parts>>::append(source, prefix)
        .map_err(Error::Storage)?;
    let mut token = ();
    loop {
        let unread = match prefix.get(cursor.next() - base..) {
            Some(bytes) => bytes,
            None => &[],
        };
        match cursor.read(unread).map_err(Error::Syntax)? {
            field::Progress::Field(field) => {
                let wire = <request::raw::Wire as Storage<R, line::Parts>>::field::<A::Error>(
                    source, &mut token, prefix, base, &field,
                )?;
                let entry = field.bind(wire).map_err(Error::Syntax)?;
                field::apply::<R, A, N>(
                    raw, admission, canonical, flags, entry, source.request().version(),
                )?;
            }
            field::Progress::More if incoming.len() > prefix.len() => {
                return Err(Error::Length { len: base.saturating_add(incoming.len()) });
            }
            field::Progress::More => return Ok(None),
            field::Progress::End(end) => return Ok(Some(end)),
        }
    }
}

thread_local! {
    pub static SETS: Cell<Vec<Vec<u8>>> = const { Cell::new(Vec::new()) };
}

pub struct Request<const START: usize = 0>;

#[derive(Clone, Copy, Default)]
pub struct Admission {
    pub fields: usize,
    pub finishes: usize,
    pub other: Option<Span>,
}

impl sark_http::h1::head::Admission for Admission {
    type Error = Infallible;
    type Input<'a> = ();
    type Admitted = Self;
    const MAX_BYTES: usize = 16 * 1024;

    fn field(&mut self, name: &[u8], _: &[u8], span: Span) -> Result<(), Infallible> {
        self.fields += 1;
        if name.eq_ignore_ascii_case(b"x-other") {
            self.other = Some(span);
        }
        Ok(())
    }

    fn finish<'a>(
        mut self,
        _: Self::Input<'a>,
        _: &sark_http::h1::head::request::Fields,
        _: RequestBody,
    ) -> Result<Self::Admitted, Infallible> {
        self.finishes += 1;
        Ok(self)
    }
}

pub const PREFIX_HOST: &[u8] = b"HoSt: local\r\n\r\n";
pub const PREFIX_LENGTH: &[u8] = b"Content-Length: invalid\r\n\r\n";
pub const OWNED_HEAD: &[u8] =
    b"POST / HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\nX-Count: once\r\n\r\n";
pub const CSV_FIELD: &[u8] =
    b"GET / HTTP/1.1\r\nHost: local\r\nAccept-Encoding: \t,gzip, \t\r\n\r\n";
pub const INVALID_UPGRADES: [(&[u8], sark_ws::upgrade::Error); 3] = [
    (
        b"GET / HTTP/1.1\r\nHost: local\r\nSec-WebSocket-Key: invalid\r\n",
        sark_ws::upgrade::Error::Key(sark_ws::upgrade::KeyError::Length { actual: 7 }),
    ),
    (
        b"GET / HTTP/1.1\r\nHost: local\r\nSec-WebSocket-Key: invalid\r\nBroken header\r\n\r\n",
        sark_ws::upgrade::Error::Key(sark_ws::upgrade::KeyError::Length { actual: 7 }),
    ),
    (CSV_FIELD, sark_ws::upgrade::Error::Connection),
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

    pub fn upgrade_limit(extra: bool) -> Vec<u8> {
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
pub struct Header;

impl sark_http::request::Slot for Header {
    fn into_tag(self) -> storage::Slot {
        storage::Slot::exact::<0>()
    }
    fn from_tag(tag: storage::Slot) -> Result<Self, sark_http::request::Tag> {
        if tag.get() == 0 {
            Ok(Self)
        } else {
            Err(sark_http::request::Tag::new(tag.get() as u16))
        }
    }
}

impl<const START: usize> sark_http::request::Fields for Request<START> {
    type Header = Header;
    type RawHeaders = ();
    type Error = Infallible;

    fn prefix(input: &[u8]) -> sark_http::request::Prefix<Header> {
        use sark_http::request::Prefix;
        if input
            .get(..16)
            .is_some_and(|name| name.eq_ignore_ascii_case(b"accept-encoding:"))
        {
            return Prefix::User(Header, 15);
        }
        match input.get(..8) {
            Some(name)
                if name.eq_ignore_ascii_case(b"x-count:")
                    || name.eq_ignore_ascii_case(b"upgrade:") =>
            {
                Prefix::User(Header, 7)
            }
            Some(_) => Prefix::Miss(START),
            None => Prefix::Short,
        }
    }

    fn slice(name: &[u8]) -> Option<Header> {
        (name.eq_ignore_ascii_case(b"x-count")
            || name.eq_ignore_ascii_case(b"upgrade")
            || name.eq_ignore_ascii_case(b"accept-encoding"))
        .then_some(Header)
    }

    fn span(name: record::Span<'_>) -> Option<Header> {
        (name.is_equal(b"x-count")
            || name.is_equal(b"upgrade")
            || name.is_equal(b"accept-encoding"))
        .then_some(Header)
    }

    fn set(_: &mut (), _: Header, value: &[u8], _: Span) -> Result<(), Infallible> {
        SETS.with(|values| values.push(value.to_vec()));
        Ok(())
    }
}

impl<const START: usize> route::Schema for Request<START> {
    type Query = query::Discard;
    type RawParams = ();
    type Body = body::Discarded;
    type Frame = proof::Maybe;
    type Head = request::raw::Wire;
}

impl<const START: usize> route::Project for Request<START> {
    type Error<'req> = Infallible;
    type View<'req, 'd>
        = usize
    where
        'd: 'req;
    fn reject(error: Infallible) -> route::Reject {
        match error {}
    }
    fn try_view<'req, 'head: 'req, 'body: 'req, 'd: 'body>(
        _: &request::raw::Parsed<request::Head<&'head [u8]>, Self>,
        body: <body::Discarded as body::Policy>::Ready<'body, 'd>,
    ) -> Result<usize, Infallible> {
        Ok(sark_http::request::body::Ref::from(body).len())
    }
}

