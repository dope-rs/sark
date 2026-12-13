use o3::{alloc, buffer::write::Sink};
use sark_core::http::field::{Indexing, metadata::map::record::Entry};
use sark_h2::hpack::{
    capacity,
    encode::{self, Encoder},
};

pub mod bound;
pub mod stream;

pub const GET: [Entry<'static>; 4] = [
    Entry::new(b":method", b"GET"),
    Entry::new(b":scheme", b"http"),
    Entry::new(b":path", b"/"),
    Entry::new(b":authority", b"x"),
];

pub const SHORTEST_LITERALS: [(Entry<'static>, &[u8]); 3] = [
    (
        Entry::new(b":authority", b"").with_index(Indexing::Never),
        b"\x11\x00",
    ),
    (Entry::new(b":authority", b"\xff"), b"\x01\x01\xff"),
    (
        Entry::new(b":authority", b"www.example.com"),
        b"\x01\x8c\xf1\xe3\xc2\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff",
    ),
];

pub const INDEXED_AUTHORITY: &[u8] = b"\x41\x01x";
pub const MISSING_INDEXED_NAME: &[u8] = b"\x7e\x01x";
pub const FIRST_DYNAMIC: &[u8] = b"\xbe";
pub const LATE_RESIZE: &[u8] = b"\x20";
pub const OVERSIZED_INDEXED: [Entry<'static>; 2] = [
    Entry::new(&[b'n'; 64], b"x"),
    Entry::new(b"x", &[b'a'; 384]),
];

pub const DYNAMIC_REFERENCES: [Entry<'static>; 7] = [
    GET[0],
    GET[1],
    GET[2],
    GET[3],
    Entry::new(b"x-a", b"v"),
    Entry::new(b"x-b", b"v"),
    Entry::new(b"x-a", b"v"),
];

pub struct Fields<'a> {
    entries: &'a [Entry<'a>],
}

impl<'a> Fields<'a> {
    pub const fn new(entries: &'a [Entry<'a>]) -> Self {
        Self { entries }
    }

    pub fn try_encode(self) -> Result<Vec<u8>, Build> {
        let mut encoder = Encoder::try_new(4096).map_err(Build::Capacity)?;
        self.try_with(&mut encoder).map_err(Build::Encode)
    }

    pub fn try_with(self, encoder: &mut Encoder) -> Result<Vec<u8>, encode::Error> {
        let mut out = Vec::new();
        encoder.try_encode(self.entries.iter().copied(), &mut out)?;
        Ok(out)
    }

    pub fn try_never(self) -> Result<Vec<u8>, alloc::Error> {
        let mut out = Vec::new();
        for field in self.entries {
            out.write_byte(0x10)?;
            for bytes in [field.name, field.value] {
                bound::Literal::try_shortest(bytes, &mut out)?;
            }
        }
        Ok(out)
    }
}

pub const MALFORMED_DROPPED: [Entry<'static>; 5] = [
    Entry::new(b":method", b"GET"),
    Entry::new(b":scheme", b"http"),
    Entry::new(b":authority", b"x"),
    Entry::new(b":path", b"/"),
    Entry::new(b"x-dropped", b"aaaaaaaaaaaa "),
];

#[derive(Debug)]
pub enum Build {
    Capacity(capacity::Error),
    Encode(encode::Error),
}
