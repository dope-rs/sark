mod known;
mod sealed;

pub use known::Known;
use o3::{
    alloc::{self, BoxSliceExt as _},
    buffer::storage::inline,
};

use crate::field;

/// An owned, case-sensitive HTTP token with inline storage for short extensions.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Method(Kind);

#[derive(Debug, PartialEq, Eq, Hash)]
enum Kind {
    Known(Known),
    Trace,
    Query,
    Inline(inline::Bytes<15>),
    Owned(Box<[u8]>),
}

impl Method {
    pub const GET: Self = Self(Kind::Known(Known::Get));
    pub const POST: Self = Self(Kind::Known(Known::Post));
    pub const PUT: Self = Self(Kind::Known(Known::Put));
    pub const PATCH: Self = Self(Kind::Known(Known::Patch));
    pub const DELETE: Self = Self(Kind::Known(Known::Delete));
    pub const HEAD: Self = Self(Kind::Known(Known::Head));
    pub const OPTIONS: Self = Self(Kind::Known(Known::Options));
    pub const CONNECT: Self = Self(Kind::Known(Known::Connect));
    pub const TRACE: Self = Self(Kind::Trace);
    pub const QUERY: Self = Self(Kind::Query);

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        if let Some(known) = Known::from_bytes(bytes) {
            return Ok(known.into());
        }
        if bytes == b"TRACE" {
            return Ok(Self::TRACE);
        }
        if bytes == b"QUERY" {
            return Ok(Self::QUERY);
        }
        field::Name::try_bytes(bytes).map_err(Error::Syntax)?;
        Ok(Self(match inline::Bytes::from_slice(bytes) {
            Ok(short) => Kind::Inline(short),
            Err(_) => Kind::Owned(Box::try_copy(bytes).map_err(Error::Allocation)?),
        }))
    }

    pub fn as_str(&self) -> &str {
        sealed::text(&self.0)
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.as_str().as_bytes()
    }
}

impl Default for Method {
    fn default() -> Self {
        Self::GET
    }
}

const _: () = assert!(size_of::<Method>() <= 3 * size_of::<usize>());

impl From<Known> for Method {
    fn from(method: Known) -> Self {
        Self(Kind::Known(method))
    }
}

/// Exact token syntax or extension storage failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Syntax(field::Error),
    Allocation(alloc::Exhausted),
}
