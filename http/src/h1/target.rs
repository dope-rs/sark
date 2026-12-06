//! HTTP/1 request-target and authority admission.

use crate::{
    field::{self, scan::Match},
    h1::head::line::Version,
    method::Known,
    request::{self, span},
    uri::{self, path},
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    InvalidHost,
    MissingHost,
    EmptyAuthority,
    InvalidTarget,
    Path(path::Error),
    Authority(uri::Error),
    Span(Operation, span::Error),
    Layout(request::Error),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostError {
    Authority(uri::Error),
    Duplicate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Invalid;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
#[derive(Debug)]
pub enum Operation {
    Path,
    Query,
    Authority,
    PathShift,
    QueryShift,
    AuthorityShift,
}

impl Operation {
    fn check(self, start: usize, len: usize) -> Result<span::Span, Error> {
        match span::Span::checked(start, len) {
            Ok(span) => Ok(span),
            Err(cause) => Err(Error::Span(self, cause)),
        }
    }

    fn shift(self, span: span::Span, base: usize) -> Result<span::Span, Error> {
        match span.shifted(base) {
            Ok(span) => Ok(span),
            Err(cause) => Err(Error::Span(self, cause)),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Host {
    Empty,
    Authority,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Request {
    host: Option<Host>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Form {
    Origin,
    Absolute,
    Authority,
    Asterisk,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Kind {
    Origin,
    AbsolutePath,
    AbsoluteRoot,
    AbsoluteOpaque,
    Authority,
    Asterisk,
}

/// Validated target ranges, relative until [`Target::shifted`] binds an owner.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Target {
    pub(super) ranges: Ranges,
    pub(super) shape: Shape,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Shape {
    authority: Option<span::Span>,
    kind: Kind,
}

impl Shape {
    pub(super) const ORIGIN: Self = Self {
        authority: None,
        kind: Kind::Origin,
    };
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Ranges {
    path: span::Span,
    query: Option<span::Span>,
}

impl Ranges {
    pub(super) fn try_new(scan: path::Plan, base: usize) -> Result<Self, Error> {
        let path = Operation::Path.check(base, scan.path_end())?;
        let query = match scan.query() {
            Some(start) => {
                Some(Operation::Query.check(base + start.get(), scan.end() - start.get())?)
            }
            None => None,
        };
        Ok(Self { path, query })
    }
}

impl Target {
    pub fn parse(method: &[u8], target: &[u8]) -> Result<Self, Error> {
        if field::Error::name(method).is_err() {
            return Err(Error::InvalidTarget);
        }
        Self::for_method(Self::method(method), target)
    }

    pub(super) fn method(bytes: &[u8]) -> Option<Known> {
        match bytes {
            b"CONNECT" => Some(Known::Connect),
            b"OPTIONS" => Some(Known::Options),
            _ => None,
        }
    }

    fn for_method(method: Option<Known>, target: &[u8]) -> Result<Self, Error> {
        if target.is_empty() {
            return Err(Error::InvalidTarget);
        }
        if target == b"*" {
            return if method == Some(Known::Options) {
                Ok(Self {
                    ranges: Ranges::default(),
                    shape: Shape {
                        authority: None,
                        kind: Kind::Asterisk,
                    },
                })
            } else {
                Err(Error::InvalidTarget)
            };
        }
        if method == Some(Known::Connect) {
            return if uri::Authority::has_nonempty_port(target) == Ok(true) {
                Ok(Self {
                    ranges: Ranges::default(),
                    shape: Shape {
                        authority: Some(Operation::Authority.check(0, target.len())?),
                        kind: Kind::Authority,
                    },
                })
            } else {
                Err(Error::InvalidTarget)
            };
        }
        if target[0] == b'/' {
            let scan = path::Scan::new(target).complete().map_err(Error::Path)?;
            return Ok(Self {
                ranges: Ranges::try_new(scan, 0)?,
                shape: Shape::ORIGIN,
            });
        }

        let rest = scheme(target).ok_or(Error::InvalidTarget)?;
        let rest_at = target.len() - rest.len();
        let (auth, path_at, suffix) = if let Some(rest) = rest.strip_prefix(b"//") {
            let span_at = rest_at + 2;
            let (value, suffix) = match Match::find2(b'/', b'?', rest) {
                Some(found) => (found.prefix(), found.tail()),
                None => (rest, &[][..]),
            };
            let auth = if value.is_empty() {
                None
            } else {
                uri::Authority::validate(value).map_err(Error::Authority)?;
                Some(Operation::Authority.check(span_at, value.len())?)
            };
            (auth, span_at + value.len(), suffix)
        } else {
            (None, rest_at, rest)
        };

        let scan = path::Scan::new(suffix).complete().map_err(Error::Path)?;
        let ranges = Ranges::try_new(scan, path_at)?;
        let kind = if ranges.path.is_empty() {
            Kind::AbsoluteRoot
        } else if suffix.starts_with(b"/") {
            Kind::AbsolutePath
        } else {
            Kind::AbsoluteOpaque
        };
        Ok(Self {
            ranges,
            shape: Shape {
                authority: auth,
                kind,
            },
        })
    }

    pub(super) fn at(method: Option<Known>, bytes: &[u8], base: usize) -> Result<Self, Error> {
        Self::for_method(method, bytes)?.shifted(base)
    }

    pub fn shifted(self, base: usize) -> Result<Self, Error> {
        Ok(Self {
            ranges: Ranges {
                path: Operation::PathShift.shift(self.ranges.path, base)?,
                query: self
                    .ranges
                    .query
                    .map(|span| Operation::QueryShift.shift(span, base))
                    .transpose()?,
            },
            shape: Shape {
                authority: self
                    .shape
                    .authority
                    .map(|span| Operation::AuthorityShift.shift(span, base))
                    .transpose()?,
                kind: self.shape.kind,
            },
        })
    }

    pub const fn form(self) -> Form {
        match self.shape.kind {
            Kind::Origin => Form::Origin,
            Kind::AbsolutePath | Kind::AbsoluteRoot | Kind::AbsoluteOpaque => Form::Absolute,
            Kind::Authority => Form::Authority,
            Kind::Asterisk => Form::Asterisk,
        }
    }

    /// The source range backing the normalized route path. An empty range is
    /// intentional for an absolute URI whose omitted path routes as `/`.
    pub const fn path_span(self) -> span::Span {
        self.ranges.path
    }

    pub const fn query_span(self) -> Option<span::Span> {
        self.ranges.query
    }

    pub const fn authority(self) -> Option<span::Span> {
        self.shape.authority
    }

    pub(crate) fn layout(
        self,
        target: span::Span,
        span: span::Span,
    ) -> Result<request::Layout, Error> {
        let (form, route) = match self.shape.kind {
            Kind::Origin | Kind::AbsolutePath => (request::Form::Path, Some(self.ranges.path)),
            Kind::AbsoluteRoot => (request::Form::Root, Some(self.ranges.path)),
            Kind::AbsoluteOpaque => (request::Form::Path, None),
            Kind::Authority => (request::Form::Authority, None),
            Kind::Asterisk => (request::Form::Asterisk, None),
        };
        let selected = (!matches!(form, request::Form::Authority)).then_some(span);
        request::Layout::try_new(form, target, selected, route).map_err(Error::Layout)
    }

    /// Projects the path used by an origin router without allocating or
    /// rewriting the original request-target.
    pub fn route_path<'a>(&self, request: &'a [u8]) -> Option<&'a [u8]> {
        match self.shape.kind {
            Kind::Origin | Kind::AbsolutePath => self.ranges.path.get(request),
            Kind::AbsoluteRoot => Some(b"/"),
            Kind::Authority | Kind::Asterisk => Some(b"*"),
            Kind::AbsoluteOpaque => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Source {
    Empty,
    Host,
    Target,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Policy {
    AllowEmpty,
    Require,
}

impl Request {
    pub fn try_host(self, value: &[u8]) -> Result<Self, HostError> {
        let host = Host::parse(value).map_err(HostError::Authority)?;
        self.with_host(host)
    }

    pub(crate) fn with_host(self, host: Host) -> Result<Self, HostError> {
        match self.host {
            None => Ok(Self { host: Some(host) }),
            Some(_) => Err(HostError::Duplicate),
        }
    }

    pub const fn has_host(self) -> bool {
        self.host.is_some()
    }

    /// Finalizes authority semantics from a request-target that was already
    /// validated by the request-line parser.
    pub fn finish(self, target: Target, version: Version, policy: Policy) -> Result<Source, Error> {
        if version == Version::Eleven && self.host.is_none() {
            return Err(Error::MissingHost);
        }

        match target.form() {
            Form::Authority => Ok(Source::Target),
            Form::Absolute if target.shape.authority.is_some() => Ok(Source::Target),
            Form::Origin | Form::Asterisk if self.host == Some(Host::Authority) => Ok(Source::Host),
            _ => match policy {
                Policy::Require => Err(Error::EmptyAuthority),
                Policy::AllowEmpty => Ok(Source::Empty),
            },
        }
    }
}

impl Host {
    pub fn parse(value: &[u8]) -> Result<Self, uri::Error> {
        Self::parse_trimmed(field::Error::trim_ows(value))
    }

    pub(crate) fn parse_trimmed(value: &[u8]) -> Result<Self, uri::Error> {
        if value.is_empty() {
            return Ok(Self::Empty);
        }
        uri::Authority::validate(value)?;
        Ok(Self::Authority)
    }
}

fn scheme(value: &[u8]) -> Option<&[u8]> {
    let mut bytes = value.iter();
    if !bytes.next()?.is_ascii_alphabetic() {
        return None;
    }
    while let Some(&byte) = bytes.next() {
        if byte == b':' {
            return Some(bytes.as_slice());
        }
        if !(byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.')) {
            return None;
        }
    }
    None
}

const _: () = assert!(core::mem::size_of::<Target>() <= 4 * core::mem::size_of::<usize>());
const _: () =
    assert!(core::mem::size_of::<Option<span::Span>>() == core::mem::size_of::<span::Span>());
const _: () = assert!(core::mem::size_of::<Request>() == 1);
const _: () = assert!(core::mem::size_of::<Operation>() == 1);
const _: () = assert!(core::mem::size_of::<Error>() == 5 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Option<Error>>() == core::mem::size_of::<Error>());
