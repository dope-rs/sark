use o3::buffer::{self, bytes::window, storage::Shared};
use std::{cell::Cell, convert::Infallible, num::NonZero};

use dope_test::alloc::Tracker;
use sark_core::{
    request::{Projection, Wire, frame::proof},
    route::{self, field::query},
};
use sark_h1::{
    session::serve::ReadHead,
    wire::{Failure, head::Header, recv::BODY_CAPACITY},
};
use sark_http::field::head::{Flags, Qualities};
use sark_http::h1::{
    field::{Cursor, End, syntax},
    head::{self, request::Fields},
};
use sark_http::request::{self, Form, Layout, Prefix, Slot, Source, Tag};
use sark_http::{
    field::metadata::{map::record, section::storage},
    h1::head::line::{self, error},
    request::span::Span,
};
use sark_ws::upgrade;

thread_local! {
    pub static EXPECTED: Cell<Option<&'static [u8]>> = const { Cell::new(None) };
}

pub struct Request;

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

type Captured<A> = Header<Request, Wire, line::Parts, A>;
type ResultOf<T, A> = Result<T, head::Error<Infallible, <A as head::Admission>::Error>>;
type Retained = <Wire as Projection<Request>>::Data<Shared>;

#[derive(Debug)]
pub enum Setup {
    Line(error::Request),
    Incomplete,
    Cursor(syntax::Error),
    Layout(request::Error),
    Retain(Failure),
}

pub struct Scan<'a, A> {
    line: line::Request<&'a [u8]>,
    cursor: Cursor,
    permit: A,
    pub canonical: Fields,
    flags: Flags,
}

impl<'a, A: head::Admission> Scan<'a, A> {
    pub fn try_new(line: line::Request<&'a [u8]>) -> Result<Self, Setup> {
        Ok(Self {
            line,
            cursor: Cursor::after(&line, 128).map_err(Setup::Cursor)?,
            permit: A::default(),
            canonical: Fields::default(),
            flags: Flags::default(),
        })
    }

    pub fn read(&mut self) -> ResultOf<Option<End>, A> {
        self.cursor.scan::<Request, A, false>(
            &mut (),
            &mut self.permit,
            &mut self.canonical,
            &mut self.flags,
            self.line.as_ref(),
            self.line.version(),
        )
    }

    pub fn capture(self) -> ResultOf<Captured<A>, A> {
        let len = NonZero::new(self.line.as_ref().len()).ok_or(head::Error::Length { len: 0 })?;
        Ok(Header {
            source: self.line.try_snapshot(len).map_err(head::Error::Storage)?,
            cursor: self.cursor,
            admission: self.permit,
            canonical: self.canonical,
            flags: self.flags,
            raw: Default::default(),
            token: (),
            params: (),
        })
    }

    pub fn pending(mut self) -> ResultOf<Captured<A>, A> {
        assert!(self.read()?.is_none());
        self.capture()
    }

    pub fn complete(mut self, suffix: &[u8]) -> ResultOf<(Fields, A), A> {
        if self.read()?.is_some() {
            return Ok((self.canonical, self.permit));
        }
        let version = self.line.version();
        let mut header = self.capture()?;
        assert!(header.resume::<false>(suffix)?.is_some());
        assert_eq!(header.source.request().version(), version);
        Ok((header.canonical, header.admission))
    }
}

impl Request {
    pub fn line<S: buffer::raw::Source>(source: S) -> Result<line::Request<S>, Setup> {
        line::Request::parse_with(source, u8::MAX)
            .map_err(Setup::Line)?
            .ok_or(Setup::Incomplete)
    }

    pub fn retain(
        mut cursor: window::Cursor<'_, '_, BODY_CAPACITY>,
        len: usize,
    ) -> Result<(Retained, usize), Setup> {
        let origin = Self::line(&mut cursor)?;
        let layout = Layout::try_new(
            Form::Path,
            origin.target_span(),
            None,
            Some(origin.plan().path_span()),
        )
        .map_err(Setup::Layout)?;
        let end = NonZero::new(len as u32).ok_or(Setup::Incomplete)?;
        let (owner, count) = Tracker::count(|| {
            ReadHead::<Self, Wire, line::Parts>::retained(&origin, end, layout, (), ())
        });
        Ok((owner.map_err(Setup::Retain)?, count))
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
        let len = limit + extra;
        let mut input = Vec::with_capacity(len + 128 * 1024);
        input.extend_from_slice(Self::PREFIX);
        while input.len() + 2 < len {
            input.extend_from_slice(b"x-pad:");
            input.resize((input.len() + 1024).min(len - 4), b'x');
            input.extend_from_slice(b"\r\n");
        }
        input.extend_from_slice(b"\r\n");
        input.resize(len + 128 * 1024, 0xa5);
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

impl request::Fields for Request {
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
            Some(_) => Prefix::Miss(0),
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
        assert_eq!(EXPECTED.take(), Some(value));
        Ok(())
    }
}

impl route::Schema for Request {
    type Query = query::Discard;
    type RawParams = ();
    type Body = ();
    type Frame = proof::Plan;
    type Head = Wire;
    type View<'req, 'd, O: Source + 'req, B>
        = ()
    where
        'd: 'req;
}
