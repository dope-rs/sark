use std::{
    iter::{Chain, Copied},
    slice::Iter,
};

use sark_core::http::field::{
    self, Indexing,
    metadata::{
        self,
        map::{self, record::Entry},
    },
};
use sark_grpc::Code;
use sark_h2::conn;

pub const REQUEST: [Entry<'_>; 5] = [
    Entry::new(b":method", b"POST"),
    Entry::new(b":scheme", b"https"),
    Entry::new(b":path", b"/service/method"),
    Entry::new(b"content-type", b"application/grpc+proto"),
    Entry::new(b"te", b"trailers"),
];
pub const RESPONSE: [Entry<'_>; 2] = [
    Entry::new(b":status", b"200"),
    Entry::new(b"content-type", b"application/grpc+proto"),
];
pub const TRAILERS: [Entry<'_>; 1] = [Entry::new(b"grpc-status", b"0")];
pub const STATUS: [Entry<'_>; 4] = [
    Entry::new(b"grpc-status", b"3").with_index(Indexing::Never),
    Entry::new(b"grpc-message", b"terminal%20%E2%98%83%0A").with_index(Indexing::Never),
    Entry::new(b"grpc-status-details-bin", DETAILS_ENCODED).with_index(Indexing::Never),
    Entry::new(b"x-trace", b"42"),
];

pub struct Fields<'a, S>(pub &'a [Entry<'a>], pub S);

impl<'data, S: AsRef<[Entry<'data>]>> metadata::Metadata for Fields<'data, S> {
    type Iter<'a>
        = Copied<Chain<Iter<'a, Entry<'a>>, Iter<'a, Entry<'a>>>>
    where
        Self: 'a;

    fn fields(&self) -> Self::Iter<'_> {
        self.0.iter().chain(self.1.as_ref()).copied()
    }
}

impl<'a> Fields<'a, [Entry<'a>; 2]> {
    pub const fn details((code, details): (&'a [u8], &'a [u8])) -> Self {
        Self(
            &[],
            [
                Entry::new(b"grpc-status", code),
                Entry::new(b"grpc-status-details-bin", details),
            ],
        )
    }
}

pub struct Capture(map::Fields);

impl Capture {
    pub fn try_collect(source: impl field::Source) -> Result<map::Fields, map::Error> {
        let mut capture = Self(map::Fields::new());
        source.emit(&mut capture)?;
        Ok(capture.0)
    }
}

impl<'field> field::Sink<'field> for &mut Capture {
    type Error = map::Error;

    fn entry(self, entry: field::Entry<'field>) -> Result<Self, Self::Error> {
        self.0.push_entry(entry.as_record())?;
        Ok(self)
    }

    fn encoded_with<E: field::Encode>(
        self,
        name: field::Lower<&'field [u8]>,
        value: E,
        indexing: Indexing,
    ) -> Result<Self, Self::Error> {
        let mut writer = self
            .0
            .try_entry(name.get(), value.encoded_len(), indexing)?;
        value.try_write(&mut writer).map_err(map::Error::Write)?;
        writer.commit()?;
        Ok(self)
    }
}

pub const DETAILS: &[u8] = &[8, 3];
const DETAILS_ENCODED: &[u8] = b"CAM=";
pub const CONFLICT: (&[u8], &[u8]) = (b"3", b"CAc");
pub const DEFAULT_CODE: (&[u8], &[u8]) = (b"3", b"EgF4");
pub const OK_DETAILS: (&[u8], &[u8]) = (b"0", b"CAc");
pub const MALFORMED_DETAILS: (&[u8], &[u8]) = (b"3", b"CA");
pub const BAD_BASE64_DETAILS: (&[u8], &[u8]) = (b"0", b"A");
pub const BAD_BINARY: [&[u8]; 4] = [b"@A", b"YQ,@A", b"@A,YQ", b"YQ,@A,YQ"];
pub const INVALID_STATUS_VALUES: [(&[u8], Code); 7] = [
    (b"", Code::Internal),
    (b"-1", Code::Internal),
    (b"+0", Code::Internal),
    (b" 0", Code::InvalidArgument),
    (b"0 ", Code::InvalidArgument),
    (b"a", Code::Internal),
    (b"256", Code::Internal),
];

pub const LARGE: &[u8] = &{
    let mut bytes = [0; 3_077];
    let (head, body) = bytes.split_at_mut(5);
    head.copy_from_slice(&[8, 3, 82, 128, 24]);
    let mut index = 0;
    while index < body.len() {
        body[index] = (index * 37 % 256) as u8;
        index += 1;
    }
    bytes
};

pub const PAYLOAD: &[u8] = LARGE.split_at(5).1;

pub const CONNECTION: conn::Error = conn::Error::StreamLimit {
    active: 2,
    limit: 1,
};

const VALUE: [u8; 64] = [b'a'; 64];

pub const JOINED: [(&[u8], &[u8], Indexing); 5] = [
    (b"trace-bin", b"", Indexing::Never),
    (b"trace-bin", &VALUE, Indexing::Never),
    (b"trace-bin", b"", Indexing::Never),
    (b"trace-bin", b"", Indexing::Never),
    (b"x-after", b"after", Indexing::Allowed),
];
