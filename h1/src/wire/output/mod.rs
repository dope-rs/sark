use o3::buffer::storage;
use sark_core::life::response::{Capture, Record};
use sark_http::payload::response::dispatch::route::{self, PolicyOf};
use sark_http::{
    h1::head::request::Coding,
    owner::evidence,
    payload::{
        compress::{self, Compression, Gzip},
        response::{Encode, dispatch},
    },
};

mod error;
mod headers;
pub mod raw;
mod sealed;
pub use error::Error;
pub use headers::Headers;
pub use sealed::encoder::Encoder;

fn external(base: usize, len: usize, body: impl Encode) -> Result<storage::Exact, Error> {
    use sark_http::payload::response::Encoded;

    if base.checked_add(len).is_none() {
        return Err(Error::Overflow { base, added: len });
    }
    Encoded::<true>.build(body, len).map_err(Error::Build)
}

pub(crate) fn select_gzip<R: PolicyOf, const REQUIRED_ONLY: bool, C>(
    coding: Coding,
    gzip: &mut C,
) -> Option<&mut C> {
    let enabled = const {
        match R::POLICY.mode {
            route::Mode::Plain => false,
            route::Mode::Gzip => !REQUIRED_ONLY,
            route::Mode::RequiredGzip => true,
        }
    };
    (enabled && coding.allows_gzip()).then_some(gzip)
}

fn compress(
    gzip: &mut impl Compression,
    bytes: &[u8],
    required: bool,
) -> Result<Option<compress::Frozen>, Error> {
    if required {
        gzip.try_encode(bytes).map(Some).map_err(Error::Compression)
    } else {
        Ok(gzip.encode(bytes))
    }
}

pub(crate) fn copied<const POLLED: bool>(
    capture: &mut impl Capture<dispatch::Sync>,
    read: usize,
    written: usize,
    cause: evidence::Cause,
) {
    if !POLLED && let Some(record) = capture.record() {
        *record = Record::Copied(evidence::Copy {
            read,
            written,
            cause,
        });
    }
}

pub struct Select<const GZIP: bool>;

pub trait Selected {
    type Compression: Compression;
}

impl Selected for Select<false> {
    type Compression = ();
}

impl Selected for Select<true> {
    type Compression = Gzip;
}
