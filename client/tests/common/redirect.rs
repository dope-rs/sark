use sark_core::http::{method::Method, payload::response::status, uri::path::Error};

pub const BASE: &str = "http://example.test/start";
pub const START: &str = "/start";
pub const PAYLOAD: &[u8] = b"effect";
pub const INITIAL_TARGETS: [&str; 2] = [START, BASE];
pub const REWRITE_STATUSES: [status::Code; 3] = [
    status::Code::MOVED_PERMANENTLY,
    status::Code::FOUND,
    status::Code::SEE_OTHER,
];
pub const PRESERVED_METHODS: [(status::Code, Method); 5] = [
    (status::Code::FOUND, Method::GET),
    (status::Code::SEE_OTHER, Method::GET),
    (status::Code::SEE_OTHER, Method::HEAD),
    (status::Code::TEMPORARY_REDIRECT, Method::POST),
    (status::Code::PERMANENT_REDIRECT, Method::POST),
];
pub const START_FIELD: &[u8] = b"Location: /start\r\n";
pub const ALIAS_FIELD: &[u8] = b"Location: http://EXAMPLE.test:00080/start\r\n";
pub const NEXT_FIELD: &[u8] = b"Location: /next\r\n";
pub const BAD_UTF8: &[u8] = b"Location: /next/\xff\r\n";
const MIDDLE_FIELD: &[u8] = b"Location: /middle\r\n";
pub const SAME_TARGET_FIELDS: [&[u8]; 4] = [
    START_FIELD,
    b"Location: http://EXAMPLE.test/start\r\n",
    b"Location: http://example.test:80/start\r\n",
    ALIAS_FIELD,
];
pub const METHOD_CHAIN: [(status::Code, &[u8]); 3] = [
    (status::Code::TEMPORARY_REDIRECT, MIDDLE_FIELD),
    (status::Code::SEE_OTHER, START_FIELD),
    (status::Code::TEMPORARY_REDIRECT, MIDDLE_FIELD),
];

pub const INVALID: [(&str, Error); 4] = [
    ("/bad space/../ok", Error::Byte { at: 4, byte: b' ' }),
    ("bad space/../ok", Error::Byte { at: 3, byte: b' ' }),
    (
        "/%zz/../ok",
        Error::Escape {
            at: 1,
            first: Some(b'z'),
            second: Some(b'z'),
        },
    ),
    (
        "bad%zz/../ok",
        Error::Escape {
            at: 3,
            first: Some(b'z'),
            second: Some(b'z'),
        },
    ),
];
