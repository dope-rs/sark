use sark_core::http::{
    field::head::{self, Flags, headers::Known},
    field::text::IntError,
    h1::{
        framing::Admission,
        head::{Semantic, line::Version, request::Fields},
        target,
    },
};

pub const NO_AUTHORITY: &[u8] = b"GET / HTTP/1.0\r\n\r\n";
pub const EXPECT_VERSIONS: &[(&[u8], bool)] = &[
    (
        b"POST / HTTP/1.0\r\nHost: local\r\nContent-Length: 1\r\nExpect: 100-continue\r\n\r\n",
        false,
    ),
    (
        b"POST / HTTP/1.1\r\nHost: local\r\nContent-Length: 1\r\nExpect: 100-continue\r\n\r\n",
        true,
    ),
    (
        b"POST / HTTP/1.0\r\nHost: local\r\nContent-Length: 1\r\nExpect: 100-continue\r\nExpect: 100-continue\r\n\r\n",
        false,
    ),
    (
        b"POST / HTTP/1.1\r\nHost: local\r\nContent-Length: 1\r\nExpect: \r\nExpect: 100-continue\r\nExpect: 100-continue\r\n\r\n",
        true,
    ),
];
pub const ACCEPT_GZIP: &[u8] = b"gzip";
pub const ENCODING_QUALITY: [(&[u8], [u16; 3]); 5] = [
    (b"", [0, 0, 1000]),
    (b"x-gzip;q=0,*;q=0.8", [800, 800, 1000]),
    (b"br;q=1,gzip;q=0.4,identity;q=0.5", [1000, 400, 500]),
    (b"br;q=0.6", [600, 400, 500]),
    (b"gzip;q=0,*;q=0,identity;q=0", [600, 0, 0]),
];
pub const INVALID_GZIP_LINE: &[u8] = b"gzip;q=0, br;q=2\r\n";
pub const INVALID_CONNECTION_LINE: &[u8] = b" \t, bad/name, \t\r\n";
pub const LENGTH_LINES: &[(&[u8], usize, usize, usize)] = &[
    (b"123\r\n", 0, 3, 3),
    (b" 123\r\n", 1, 4, 4),
    (b" 123 \t\r\n", 1, 4, 6),
    (b"\t 123 \t\r\n", 2, 5, 7),
];
pub const INVALID_LENGTH_LINES: &[(&[u8], IntError)] = &[
    (b"123x\r\n", IntError::InvalidByte),
    (b"123 \rx", IntError::InvalidByte),
    (b"\r\n", IntError::InvalidByte),
    (b"99999999999999999999999999999\r\n", IntError::Overflow),
];

pub const AUTHORITY: &[u8] = b"origin.example:443";
pub const AUTHORITY_TARGET: &[u8] = b"/items?q=1";
pub const HOST: (&[u8], &[u8]) = (b"Host", b"test.invalid");
pub const POST_FIELDS: &[(&[u8], &[u8])] = &[HOST, (b"Content-Length", b"1")];

pub trait Framing: Sized {
    fn from_headers(headers: &[(&[u8], &[u8])]) -> Result<Self, head::Error>;
    fn admit(self, method: &[u8], target: &[u8]) -> Result<Admission, Semantic>;
}

impl Framing for Fields {
    fn from_headers(headers: &[(&[u8], &[u8])]) -> Result<Self, head::Error> {
        let mut fields = Self::default();
        let mut flags = Flags::default();
        for &(name, value) in headers {
            if let Some(known) = Known::from_name(name) {
                known.apply(&mut fields, &mut flags, value, Version::Eleven)?;
            }
        }
        Ok(fields)
    }

    fn admit(self, method: &[u8], target: &[u8]) -> Result<Admission, Semantic> {
        let target = target::Target::parse(method, target).map_err(Semantic::Authority)?;
        self.admit_target(target, Version::Eleven, target::Policy::Require)
    }
}
