use o3::buffer::{
    storage,
    write::{Sink as _, consume},
};
use sark_core::http::h1::head::{
    Limit, ParseError,
    request::{Parts, trace},
};

#[derive(Debug)]
pub enum Build {
    Incomplete,
    Capacity { length: usize, spare: usize },
    Allocation(storage::AllocError),
    Write(consume::Error),
    Parse(ParseError<trace::Error>),
}

pub const REPLACEMENTS: &[&[u8]] = &[
    b"POST /items HTTP/1.1\r\ntraceparent: x\r\nHost: example.test\r\nContent-Length: 4\r\n\r\nbody",
    b"POST /items HTTP/1.1\r\nHost: example.test\r\ntraceparent:\r\nContent-Length: 4\r\n\r\nbody",
    b"POST http://example.test/items HTTP/1.1\r\ntraceparent: malformed\r\nHost: example.test\r\nContent-Length: 4\r\n\r\nbody",
    b"POST /items HTTP/1.1\r\ntraceparent: this-invalid-parent-is-longer-than-the-replacement-value-and-retains-padding\r\nHost: example.test\r\nContent-Length: 4\r\n\r\nbody",
];

pub const VALID: &[&[u8]] = &[
    b"00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
    b"01-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
    b"0a-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01-opaque",
];

pub const INVALID: &[&[u8]] = &[
    b"00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01-opaque",
    b"01-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01opaque",
    b"ff-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
    b"0A-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
    b"00-Aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
    b"00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-Bbbbbbbbbbbbbbbb-01",
    b"00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-0A",
];

pub trait Read {
    fn try_read(&self, spare: usize) -> Result<trace::Owned, Build>;
}

impl Read for [u8] {
    fn try_read(&self, spare: usize) -> Result<trace::Owned, Build> {
        let capacity = self.len().checked_add(spare).ok_or(Build::Capacity {
            length: self.len(),
            spare,
        })?;
        let mut bytes = storage::Owned::try_with(capacity).map_err(Build::Allocation)?;
        bytes.write_slice(self).map_err(Build::Write)?;
        let parts = Parts::traced(bytes, Limit::DEFAULT).map_err(Build::Parse)?;
        parts.map(Parts::into_owned).ok_or(Build::Incomplete)
    }
}
