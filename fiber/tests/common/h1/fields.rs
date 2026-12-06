use core::convert::Infallible;
use sark_http::{
    h1::{
        field::Cursor,
        head::{self, line::Version, request::Fields},
    },
    request,
};

pub const EMPTY: &[u8; 18] = b"GET / HTTP/1.1\r\n\r\n";
pub const DEFAULT: &[u8; 4] = b"none";
pub const ENCODING_VALUE: &[u8] = b"br, gzip";
pub const ENCODINGS: [(&[u8], Option<&[u8]>); 3] = [
    (EMPTY, None),
    (
        b"GET / HTTP/1.1\r\nHost: local\r\nAccept-Encoding:\r\n\r\n",
        Some(b""),
    ),
    (
        b"GET / HTTP/1.1\r\nHost: local\r\nAccept-Encoding: br\r\nAccept-Encoding: gzip\r\n\r\n",
        Some(ENCODING_VALUE),
    ),
];
pub const BAD_ENCODING: &[u8] = b"Accept-Encoding: gzip;q=2\r\n\r\n";
pub const GZIP: &[u8; 25] = b"Accept-Encoding: gzip\r\n\r\n";
pub const DUPLICATE_EXPECT: &[u8; 65] =
    b"Content-Length: 4\r\nExpect: 100-continue\r\nExpect: 100-continue\r\n\r\n";
pub const BARE_LF: &[u8; 21] = b"X-Token: good\nbad\r\n\r\n";
pub const SHORT: &[u8; 12] = b"x: \tok\t \r\n\r\n";
pub const NAME: &[u8; 7] = b"x-token";
pub const NAME_FIRST: &[u8; 4] = b"x-to";
pub const NAME_LAST: &[u8; 3] = b"ken";
pub const BLANK: &[u8; 2] = b"\r\n";
pub const HOST_LINE: &[u8; 21] = b"Host: example.com\r\n\r\n";
pub const CR_NAME: &[u8; 15] = b"x\rtoken: ok\r\n\r\n";
pub const FOLD_NAME: &[u8; 15] = b"x-token\x1a ok\r\n\r\n";
pub const MIXED_NAME: &[u8; 15] = b"X-ToKeN: ok\r\n\r\n";

pub fn long(length: usize) -> Vec<u8> {
    let mut field = b"X-Long: ".to_vec();
    field.resize(field.len() + length, b'a');
    field.extend_from_slice(b"\r\n\r\n");
    field
}

type Scanned<H, E> = Result<Option<(H, Fields)>, head::Error<E, Infallible>>;

pub fn try_scan<R: request::Fields, const NEGOTIATE: bool>(
    input: &[u8],
    mut cursor: Cursor,
    version: Version,
) -> Scanned<R::RawHeaders, R::Error> {
    let mut raw = R::RawHeaders::default();
    let mut fields = Fields::default();
    let end = cursor.scan::<R, (), NEGOTIATE>(
        &mut raw,
        &mut (),
        &mut fields,
        &mut Default::default(),
        input,
        version,
    )?;
    Ok(end.map(|_| (raw, fields)))
}
