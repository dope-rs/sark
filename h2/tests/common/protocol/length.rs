use sark_core::{
    http::field::{self, metadata::map::record::Entry},
    literal,
};

use crate::common::headers::{GET, entry};

const HEAD: [field::Entry<'static>; 4] =
    [literal!(entry(b":method", b"HEAD")), GET[1], GET[2], GET[3]];

pub const BODY: &[u8] = b"body";

pub const LENGTHS: [(&[u8], u64); 4] = [
    (b"3", 3),
    (b"4", 4),
    (b"5", 5),
    (b"18446744073709551615", u64::MAX),
];

pub const EMPTY_LENGTHS: [(&[u8], bool); 2] = [(b"0", true), (b"4", false)];

pub const EMPTY_RESPONSES: [(&[field::Entry<'static>], &[Entry<'static>]); 4] = [
    (
        &HEAD,
        &[
            Entry::new(b":status", b"200"),
            Entry::new(b"content-length", b"42"),
        ],
    ),
    (&GET, &[Entry::new(b":status", b"204")]),
    (
        &GET,
        &[
            Entry::new(b":status", b"304"),
            Entry::new(b"content-length", b"42"),
        ],
    ),
    (
        &GET,
        &[
            Entry::new(b":status", b"205"),
            Entry::new(b"content-length", b"0"),
        ],
    ),
];

pub const FORBIDDEN_LENGTHS: [(&[field::Entry<'static>], &[u8], &[u8]); 3] = [
    (&GET, b"103", b"0"),
    (&GET, b"204", b"0"),
    (&GET, b"205", b"1"),
];

pub const CONNECT: [field::Entry<'static>; 2] = [
    literal!(entry(b":method", b"CONNECT")),
    literal!(entry(b":authority", b"localhost:443")),
];

pub const CONNECT_RESPONSES: [(&[u8], &[u8]); 5] = [
    (b"200", b"42"),
    (b"204", b"42"),
    (b"205", b"42"),
    (b"400", b"3"),
    (b"400", b"4"),
];
