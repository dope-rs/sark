pub mod budget;
pub mod method;
pub mod trace;

use sark_core::http::{
    field::{
        head::Qualities,
        metadata::{map::record, section::storage},
        text::{Ascii, IntError},
    },
    h1::head::{Admission, MAX_BYTES, line},
    method::Known,
};
use sark_core::request::{
    Fields, Prefix, Slot, Tag,
    query::{Entries, Uri},
    span::Span,
};

#[derive(Clone, Copy)]
pub struct Count<const START: usize = 0>;

impl Count {
    pub fn oversized() -> Vec<u8> {
        let mut block = Vec::with_capacity(MAX_BYTES * 2);
        block.extend_from_slice(b"Host: local");
        while block.len() < MAX_BYTES - 3 {
            block.extend_from_slice(b"\r\nx-pad:");
            block.resize((block.len() + 1024).min(MAX_BYTES - 3), b'x');
        }
        block.extend_from_slice(b"\r\n\r\n");
        block
    }
}

const COUNT: storage::Slot = storage::Slot::exact::<0>();

impl Slot for Count {
    fn into_tag(self) -> storage::Slot {
        COUNT
    }

    fn from_tag(tag: storage::Slot) -> Result<Self, Tag> {
        (tag == COUNT)
            .then_some(Count)
            .ok_or(Tag::new(tag.get() as u16))
    }
}

impl<const START: usize> Fields for Count<START> {
    type Header = Count;
    type RawHeaders = bool;
    type Error = IntError;

    fn prefix(input: &[u8]) -> Prefix<Count> {
        match input.first_chunk::<8>() {
            Some(name) if name.eq_ignore_ascii_case(b"x-count:") => Prefix::User(Count, 7),
            Some(_) => Prefix::Miss(START),
            None => Prefix::Short,
        }
    }

    fn slice(name: &[u8]) -> Option<Count> {
        name.eq_ignore_ascii_case(b"x-count").then_some(Count)
    }

    fn span(name: record::Span<'_>) -> Option<Count> {
        name.is_equal(b"x-count").then_some(Count)
    }

    fn set(
        set: &mut bool,
        _: Count,
        value: &[u8],
        _: Span,
        _: Option<Qualities>,
    ) -> Result<(), IntError> {
        *set = true;
        Ascii::new(value).parse_u8().map(|_| ())
    }
}

#[derive(Default)]
pub struct Reject(pub bool);

impl Admission for Reject {
    type Error = ();

    fn field(&mut self, _: &[u8], _: &[u8], _: Span) -> Result<(), ()> {
        self.0 = true;
        Err(())
    }
}

pub const ESCAPED_REQUEST_LINE: &[u8] =
    b"OPTIONS /a/target/longer/than/eight%2f?q=%41 HTTP/1.0\r\n";
pub const ESCAPED_PATH: &[u8] = b"/a/target/longer/than/eight%2f";
pub const CONNECT_ORIGIN: &[u8] = b"CONNECT / HTTP/1.1\r\n";
pub const INVALID_ESCAPE_PREFIX: &[u8] = b"GET /%z";
pub const RESPONSE_PREFIX: &[u8] = b"HTTP/1.1 200 OK\r\nX-Proof: a";
pub const RESPONSE_SUFFIX: &[u8] = b"b\r\n\r\n";
pub const CONNECT_RESPONSES: &[&[u8]] = &[
    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nraw",
    b"HTTP/1.1 204 No Content\r\nContent-Length: x\r\nContent-Length: 7\r\nTransfer-Encoding: chunked, gzip\r\n\r\nraw",
    b"HTTP/1.0 299 Tunnel\r\nTransfer-Encoding: chunked\r\n\r\nraw",
];

#[derive(Default)]
pub struct Signed<const NAME: usize>(pub Option<i64>);

impl<const NAME: usize> line::Capture for Signed<NAME> {
    fn query<const LINE: bool>(
        &mut self,
        _: Known,
        _: &[u8],
        entries: &mut Entries<'_, false, Uri<LINE>>,
    ) {
        if let Ok(value) = entries
            .field(NAME)
            .take_integer::<{ i64::MAX as u64 }, true, true>()
        {
            self.0 = Some(value as i64);
        }
    }
}

pub const START: usize = b"GET ".len();
pub const SUFFIX: &[u8] = b" HTTP/1.1\r\n";
const WIDTH: usize = START + 128 + SUFFIX.len();

pub struct Get([u8; WIDTH]);

impl Get {
    pub const EMPTY: Self = Self([0; WIDTH]);

    pub fn line(&mut self, len: usize, fill: u8) -> &mut [u8] {
        let end = START + len;
        let raw = &mut self.0[..end + SUFFIX.len()];
        raw[..START + 1].copy_from_slice(b"GET /");
        raw[START + 1..end].fill(fill);
        raw[end..].copy_from_slice(SUFFIX);
        raw
    }
}
