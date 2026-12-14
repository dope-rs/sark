use crate::wire::Failure;
use o3::buffer::{storage, write};
use sark_core::http::{
    h1::head::request::Coding,
    owner::evidence,
    payload::{
        compress::{self, Compression, Gzip},
        fixed,
        response::{
            Encode,
            dispatch::{self, route::PolicyOf},
        },
    },
};
use sark_core::life::response::{Capture, Record};

mod error;
mod grant;
mod headers;
mod sealed;
pub use error::Error;
pub use grant::Grant;
pub use headers::Headers;
pub use sealed::encoder::Encoder;

type Header<'a> = write::raw::Slice<'a, &'a mut usize>;

pub enum Written<'d, I, N: Grant> {
    Inline(N, usize),
    Fixed(N, fixed::Body<'d>),
    External(N::Staged),
    Stream(N, I),
    Rejected(N, Failure),
}

fn external(base: usize, len: usize, body: impl Encode) -> Result<storage::Exact, Error> {
    use sark_core::http::payload::response::Encoded;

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
        if REQUIRED_ONLY {
            R::POLICY.is_required()
        } else {
            R::POLICY.allows_gzip()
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
