use o3::buffer::{self, bytes::window, storage::Shared, write::Sink as _};
use std::{cell::Cell, convert::Infallible, num::NonZero};

use dope_test::alloc::Tracker;
use sark_core::{
    http::{
        field::{
            head::{Flags, Qualities},
            metadata::{map::record, section::storage},
        },
        h1::{
            field::{Cursor, End, Progress, syntax},
            head::{
                self,
                line::{self, error},
                request::{Admitted, Fields},
            },
        },
        payload::response::Method,
    },
    request::{self, Prefix, Slot, Source, Tag, span::Span},
};
use sark_core::{
    request::{Projection, Wire, frame::proof},
    route::{self, field::query},
};
use sark_h1::{
    session::serve::{ReadHead, Scanned},
    wire::{Failure, recv::BODY_CAPACITY},
};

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
pub const BAD_KEY: &[u8] = b"GET / HTTP/1.1\r\nHost: local\r\nSec-WebSocket-Key: invalid\r\n";
pub const BROKEN: &[u8] =
    b"GET / HTTP/1.1\r\nHost: local\r\nSec-WebSocket-Key: invalid\r\nBroken header\r\n\r\n";
pub const TRANSFER_CODINGS: &[(&[u8], bool)] = &[
    (b"chunked", true),
    (b"\tChUnKeD \t", true),
    (b"gzip, chunked", false),
    (b"identity, chunked", false),
    (b"custom; level=\"one,two\", chunked", false),
    (b"gzip\r\nTransfer-Encoding: chunked", false),
];

type ResultOf<T, A> = Result<T, head::Error<Infallible, <A as head::Admission>::Error>>;
type Retained = <Wire as Projection<Request>>::Data<Shared>;

#[derive(Debug)]
pub enum Setup {
    Line(error::Request),
    Incomplete,
    Cursor(syntax::Error),
    Head(head::Error<Infallible, Infallible>),
    Retain(Failure),
}

pub struct Captured<A> {
    pub source: line::Request<window::Snapshot<BODY_CAPACITY>>,
    cursor: Cursor,
    pub admission: A,
    pub canonical: Fields,
    flags: Flags,
}

impl<A: head::Admission> Captured<A> {
    pub fn resume(&mut self, input: &[u8]) -> ResultOf<Option<End>, A> {
        let base = self.cursor.next();
        let maximum = A::MAX_BYTES.min(head::MAX_BYTES);
        let prefix = &input[..input.len().min(maximum.saturating_sub(base))];
        let prefix = End::prefix(self.source.as_ref(), prefix).unwrap_or(prefix);
        self.source
            .write_slice(prefix)
            .map_err(head::Error::Storage)?;
        let mut unread = prefix;
        loop {
            match self.cursor.read(&mut unread).map_err(head::Error::Syntax)? {
                Progress::Field(line) => {
                    let wire = self
                        .source
                        .as_ref()
                        .get(line.start()..line.wire_end())
                        .ok_or(head::Error::Syntax(syntax::Error::Invalid))?;
                    let entry = line.bind(wire).map_err(head::Error::Syntax)?;
                    entry.apply::<Request, A, false>(
                        &mut (),
                        &mut self.admission,
                        &mut self.canonical,
                        &mut self.flags,
                        self.source.version(),
                    )?;
                }
                Progress::More if input.len() > prefix.len() => {
                    return Err(head::Error::Length {
                        len: base.saturating_add(input.len()),
                    });
                }
                Progress::More => return Ok(None),
                Progress::End(end) => return Ok(Some(end)),
            }
        }
    }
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
        Ok(Captured {
            source: self.line.try_snapshot(len).map_err(head::Error::Storage)?,
            cursor: self.cursor,
            admission: self.permit,
            canonical: self.canonical,
            flags: self.flags,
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
        assert!(header.resume(suffix)?.is_some());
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

    pub fn wire(
        origin: &line::Request<&mut window::Cursor<'_, '_, BODY_CAPACITY>>,
    ) -> Result<(End, Admitted), Setup> {
        Scanned::<Self, Admission, Wire, _>::scan::<false>(
            origin,
            &mut Default::default(),
            &mut Admission::default(),
            Method::Other,
        )
        .map_err(Setup::Head)?
        .ok_or(Setup::Incomplete)
    }

    pub fn retain(
        mut cursor: window::Cursor<'_, '_, BODY_CAPACITY>,
        allocs: usize,
    ) -> Result<Retained, Setup> {
        let pointer = cursor.as_ref().as_ptr();
        let origin = Self::line(&mut cursor)?;
        let (end, wire) = Self::wire(&origin)?;
        let sample = Tracker::begin();
        let retained = ReadHead::<Self, Wire, line::Parts>::retained(
            &origin,
            end.wire_len(),
            wire.layout,
            (),
            (),
        )
        .map_err(Setup::Retain)?;
        assert_eq!(sample.finish().allocations, allocs);
        assert_eq!(retained.owner().as_ref().as_ptr() == pointer, allocs == 0);
        Ok(retained)
    }

    pub const PREFIX: &[u8] = b"GET / HTTP/1.1\r\nHost: local\r\n";
    pub const LONG_FIELDS: [&[u8]; 2] = [b"X-Other: ", b"Connection: "];
    pub const TRANSFER_PREFIX: &[u8] = b"POST / HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: ";

    pub fn long(width: usize, field: &[u8]) -> Vec<u8> {
        let mut input = Vec::with_capacity(Self::PREFIX.len() + width + 4);
        input.extend_from_slice(Self::PREFIX);
        input.extend_from_slice(field);
        input.resize(input.len() + width - field.len(), b'a');
        input.extend_from_slice(b"\r\n\r\n");
        input
    }

    pub fn bounded(len: usize) -> Vec<u8> {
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

    pub fn upgrades() -> (Vec<u8>, Vec<u8>) {
        let field = b"X-Other: valid\r\n";
        let mut input = Vec::with_capacity(Self::PREFIX.len() + 127 * field.len() + 2);
        input.extend_from_slice(Self::PREFIX);
        for _ in 1..128 {
            input.extend_from_slice(field);
        }
        let limit = [input.as_slice(), b"Sec-WebSocket-Key: invalid\r\n\r\n"].concat();
        input.extend_from_slice(b"\r\n");
        (input, limit)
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
