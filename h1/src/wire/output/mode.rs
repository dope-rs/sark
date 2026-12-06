use crate::route;
use sark_http::{
    h1::head::request::Coding,
    payload::compress::{self, Compression},
};

use crate::wire::output::Error;

pub enum Mode<'a, C: Compression> {
    Plain,
    Compress { gzip: &'a mut C, required: bool },
}

impl<'a, C: Compression> Mode<'a, C> {
    pub(crate) fn select<const REQUIRED_ONLY: bool>(
        mode: route::Mode,
        coding: Coding,
        gzip: &'a mut C,
    ) -> Self {
        match mode {
            route::Mode::Plain => Self::Plain,
            route::Mode::Gzip if REQUIRED_ONLY => Self::Plain,
            route::Mode::Gzip | route::Mode::RequiredGzip if !coding.allows_gzip() => Self::Plain,
            route::Mode::Gzip => Self::Compress {
                gzip,
                required: !coding.allows_plain(),
            },
            route::Mode::RequiredGzip => Self::Compress {
                gzip,
                required: true,
            },
        }
    }

    pub(super) fn is_required(&self) -> bool {
        matches!(self, Self::Compress { required: true, .. })
    }

    pub(super) fn encode(
        gzip: &mut C,
        bytes: &[u8],
        required: bool,
    ) -> Result<Option<compress::Frozen>, Error> {
        if required {
            gzip.try_encode(bytes).map(Some).map_err(Error::Compression)
        } else {
            Ok(gzip.encode(bytes))
        }
    }
}
