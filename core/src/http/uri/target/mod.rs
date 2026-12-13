//! Lossless absolute-URI and client-target proofs.

use std::str;

use o3::{alloc, buffer::storage::text::cut};

use crate::http::uri::{self, path};

mod plan;
pub use plan::Plan;
mod relative;
pub use relative::Relative;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Colon,
    Scheme(uri::Error),
    Separator { colon: usize, len: usize },
    UserInfo,
    Authority(uri::Error),
    Start { byte: Option<u8> },
    Origin(path::Error),
    Boundary,
    Length,
    Index { value: usize },
    Allocation(alloc::Exhausted),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Absolute<'a> {
    scheme: &'a str,
    parsed: uri::Authority<'a>,
    origin: Origin<'a>,
}

impl<'a> Absolute<'a> {
    pub fn parse(value: &'a str) -> Result<Self, Error> {
        let (scheme, raw, tail) = split(value)?;
        let parsed = uri::Authority::parse(authority(raw)?).map_err(Error::Authority)?;
        let origin = Origin(path_end(origin_start(tail)?)?);
        Ok(Self {
            scheme,
            parsed,
            origin,
        })
    }

    pub const fn scheme(self) -> &'a str {
        self.scheme
    }

    pub const fn authority(self) -> uri::Authority<'a> {
        self.parsed
    }

    pub const fn origin(self) -> Origin<'a> {
        self.origin
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Origin<'a>(cut::Point<'a>);

impl<'a> Origin<'a> {
    pub fn parse(value: &'a str) -> Result<Self, Error> {
        if !value.starts_with('/') {
            return Err(Error::Start {
                byte: value.as_bytes().first().copied(),
            });
        }
        Ok(Self(path_end(value)?))
    }
}

fn split(value: &str) -> Result<(&str, &str, &str), Error> {
    let (scheme, rest) = value.split_once(':').ok_or(Error::Colon)?;
    uri::Scheme::validate(scheme.as_bytes()).map_err(Error::Scheme)?;
    let rest = rest.strip_prefix("//").ok_or(Error::Separator {
        colon: scheme.len(),
        len: value.len(),
    })?;
    let (raw, tail) = cut::Point::before::<b'/', b'?', b'#'>(rest);
    Ok((scheme, raw, tail))
}

fn origin_start(value: &str) -> Result<&str, Error> {
    match value.as_bytes().first() {
        Some(b'/' | b'?') | None => Ok(value),
        Some(byte) => Err(Error::Start { byte: Some(*byte) }),
    }
}

impl<'a> From<&'a Target> for Origin<'a> {
    fn from(target: &'a Target) -> Self {
        Self(target.0.tail())
    }
}

fn authority(raw: &str) -> Result<&[u8], Error> {
    if raw.as_bytes().contains(&b'@') {
        return Err(Error::UserInfo);
    }
    Ok(raw.as_bytes())
}

fn host(raw: &str) -> Result<usize, Error> {
    uri::host_end(authority(raw)?).map_err(Error::Authority)
}

fn path_len(value: &str) -> Result<u32, Error> {
    let scan = path::Scan::new(value.as_bytes())
        .complete()
        .map_err(Error::Origin)?;
    let end = scan.path_end();
    u32::try_from(end).map_err(|_error| Error::Index { value: end })
}

fn path_end(value: &str) -> Result<cut::Point<'_>, Error> {
    let index = path_len(value)?;
    cut::Point::try_new(value, index).ok_or(Error::Index {
        value: index as usize,
    })
}

impl From<cut::Error> for Error {
    fn from(error: cut::Error) -> Self {
        match error {
            cut::Error::Boundary => Self::Boundary,
            cut::Error::Length => Self::Length,
            cut::Error::Index { value } => Self::Index { value },
            cut::Error::Allocation(error) => Self::Allocation(error),
        }
    }
}

/// An owned URI target with one admitted authority and origin form.
///
/// Component offsets retain the parser's bounds and grammar proofs. [`Self::try_clone`]
/// copies the owned bytes; targets never share reference-counted storage.
#[derive(Debug)]
pub struct Target(cut::Owner<3, b'/'>);

impl Target {
    pub fn parse(value: &str) -> Result<Self, Error> {
        let (cuts, edit) = Plan::layout(value)?;
        Ok(Self(cut::Plan::<3, b'/', Plan>::try_copy(
            value, cuts, edit,
        )?))
    }

    pub fn new(raw: &str, origin: Origin<'_>) -> Result<Self, Error> {
        Ok(Self(cut::Owner::try_new(raw, host(raw)?, origin.0)?))
    }

    pub fn scheme_str(&self) -> Option<&str> {
        self.0.first()
    }

    /// Copies the admitted bytes and offsets without parsing again.
    pub fn try_clone(&self) -> Result<Self, alloc::Exhausted> {
        self.0.try_clone().map(Self)
    }

    pub fn authority(&self) -> &str {
        self.0.middle().as_str()
    }

    /// The host spelling in the authority, including IPv6 brackets.
    pub fn host_raw(&self) -> &str {
        self.0.middle().split().0
    }

    pub fn path(&self) -> &str {
        self.0.tail().split().0
    }

    pub fn path_query(&self) -> &str {
        self.0.tail().as_str()
    }

    pub fn retarget(self, raw: &str) -> Result<Self, Error> {
        Ok(Self(self.0.try_middle(raw, host(raw)?)?))
    }

    pub fn with_origin(&self, origin: Origin<'_>) -> Result<Self, Error> {
        Ok(Self(self.0.try_tail(origin.0)?))
    }

    /// Removes dot segments while retaining the admitted component syntax.
    pub fn normalize(self) -> Result<Self, Error> {
        let relative = Relative::from_target(&self);
        if !relative.has_dots() {
            return Ok(self);
        }
        relative.normalized(&self)
    }

    /// Borrows the authority components proved when this target was admitted.
    pub fn parts(&self) -> uri::Authority<'_> {
        self.host_parts().1
    }

    pub fn host_parts(&self) -> (cut::Point<'_>, uri::Authority<'_>) {
        let point = self.0.middle();
        let (host, port) = point.split();
        let parts = uri::Authority::new(host.as_bytes(), port.as_bytes().get(1..));
        (point, parts)
    }
}

impl AsRef<str> for Target {
    fn as_ref(&self) -> &str {
        self.0.as_str()
    }
}

impl str::FromStr for Target {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if !value.contains("://") {
            let root = const { cut::Point::try_new("/", 1) }.ok_or(Error::Index { value: 1 })?;
            return Self::new(value, Origin(root));
        }
        Self::parse(value)
    }
}

impl PartialEq for Target {
    fn eq(&self, other: &Self) -> bool {
        let scheme = match (self.scheme_str(), other.scheme_str()) {
            (Some(left), Some(right)) => left.eq_ignore_ascii_case(right),
            (None, None) => true,
            _ => false,
        };
        scheme
            && self.authority().eq_ignore_ascii_case(other.authority())
            && self.path_query() == other.path_query()
    }
}

impl Eq for Target {}

const _: () = assert!(core::mem::size_of::<Absolute<'_>>() <= 9 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Origin<'_>>() <= 3 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Target>() <= 4 * core::mem::size_of::<usize>());
