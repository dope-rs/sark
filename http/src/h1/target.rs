//! HTTP/1 request-target and authority admission.

use core::{convert::Infallible, num::NonZero};

use crate::{
    field::{
        self,
        scan::{self, Match},
    },
    h1::head::line::{self, Capture, Version},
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
pub(crate) struct Request(Received);

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Received {
    #[default]
    Missing,
    Empty,
    Authority(Option<span::Span>),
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
    ranges: Ranges,
    shape: Shape,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Shape {
    authority: Option<span::Span>,
    kind: Kind,
}

#[derive(Clone, Copy)]
pub(super) struct Route(span::Span, Shape);

impl Route {
    pub(super) const fn target(self, query: Option<span::Span>) -> Target {
        Target {
            ranges: Ranges {
                path: self.0,
                query,
            },
            shape: self.1,
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Ranges {
    path: span::Span,
    query: Option<span::Span>,
}

impl Ranges {
    fn try_new(scan: path::Plan, base: usize) -> Result<Self, Error> {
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
    pub(super) const fn route(self) -> Route {
        Route(self.ranges.path, self.shape)
    }

    pub(super) const fn from_parts(path: span::Span, plan: Option<Self>) -> Self {
        match plan {
            Some(plan) => plan,
            None => Self {
                ranges: Ranges { path, query: None },
                shape: Shape {
                    authority: None,
                    kind: Kind::Origin,
                },
            },
        }
    }

    /// The admitted path and optional query bound the entire origin span.
    pub(super) fn origin(
        scan: path::Plan,
        base: usize,
    ) -> Result<(span::Span, Option<Self>), Error> {
        let ranges = Ranges::try_new(scan, base)?;
        if ranges.query.is_none() {
            return Ok((ranges.path, None));
        }
        let first = NonZero::<u32>::MIN.saturating_add(base as u32);
        let whole = span::Span::from_start(scan.end() as u32).shifted_to(first);
        let shape = Shape {
            authority: None,
            kind: Kind::Origin,
        };
        Ok((whole, Some(Self { ranges, shape })))
    }

    pub fn parse(method: &[u8], target: &[u8]) -> Result<Self, Error> {
        if field::Name::try_bytes(method).is_err() {
            return Err(Error::InvalidTarget);
        }
        Self::for_method::<Infallible>(Self::method(method), target, 0, None)
    }

    pub(super) fn method(bytes: &[u8]) -> Option<Known> {
        match bytes {
            b"CONNECT" => Some(Known::Connect),
            b"OPTIONS" => Some(Known::Options),
            _ => None,
        }
    }

    fn for_method<C: Capture>(
        method: Option<Known>,
        target: &[u8],
        base: usize,
        capture: Option<(Known, &mut C)>,
    ) -> Result<Self, Error> {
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
            return if uri::Authority::check(target) == Ok(true) {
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
            let (whole, plan) = Self::origin(scan, 0)?;
            return Ok(Self::from_parts(whole, plan));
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
                uri::Authority::check(value).map_err(Error::Authority)?;
                Some(Operation::Authority.check(span_at, value.len())?)
            };
            (auth, span_at + value.len(), suffix)
        } else {
            (None, rest_at, rest)
        };

        let rest = scan::after::<{ scan::PATH }>(suffix);
        let (scan, _) = line::scan_target::<false, _>(suffix, rest, base + path_at, capture)
            .map_err(Error::Path)?;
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

    pub(super) fn at<C: Capture>(
        method: Option<Known>,
        bytes: &[u8],
        base: usize,
        capture: Option<(Known, &mut C)>,
    ) -> Result<Self, Error> {
        Self::for_method(method, bytes, base, capture)?.shifted(base)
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

    pub(super) fn projection(
        self,
        peer: span::Span,
    ) -> (request::Form, Option<span::Span>, Option<span::Span>) {
        let (form, route) = match self.shape.kind {
            Kind::Origin | Kind::AbsolutePath => (request::Form::Path, Some(self.ranges.path)),
            Kind::Asterisk => (request::Form::Asterisk, None),
            Kind::AbsoluteRoot => (request::Form::Root, Some(self.ranges.path)),
            Kind::AbsoluteOpaque => (request::Form::Path, None),
            Kind::Authority => return (request::Form::Authority, None, None),
        };
        (form, Some(peer), route)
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

#[derive(Clone, Copy)]
pub(in crate::h1) enum Selected {
    Empty,
    Host(Option<span::Span>),
    Target(span::Span),
}

impl Selected {
    pub(super) fn source(&self) -> Source {
        match self {
            Self::Empty => Source::Empty,
            Self::Host(_) => Source::Host,
            Self::Target(_) => Source::Target,
        }
    }

    pub(super) fn location(self) -> Option<Option<span::Span>> {
        match self {
            Self::Empty => None,
            Self::Host(span) => Some(span),
            Self::Target(span) => Some(Some(span)),
        }
    }

    pub(super) fn span(self) -> Result<span::Span, Error> {
        self.location()
            .ok_or(Error::EmptyAuthority)?
            .ok_or(Error::InvalidHost)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Policy {
    AllowEmpty,
    Require,
}

impl Request {
    pub(crate) fn record_value(
        &mut self,
        value: &[u8],
        location: Option<span::Span>,
    ) -> Result<(), HostError> {
        let host = Host::parse(value).map_err(HostError::Authority)?;
        self.record(matches!(host, Host::Empty), location)
    }

    pub(crate) fn record(
        &mut self,
        empty: bool,
        location: Option<span::Span>,
    ) -> Result<(), HostError> {
        if !matches!(self.0, Received::Missing) {
            return Err(HostError::Duplicate);
        }
        self.0 = if empty {
            Received::Empty
        } else {
            Received::Authority(location)
        };
        Ok(())
    }

    pub(super) fn select(
        self,
        target: Target,
        version: Version,
        policy: Policy,
    ) -> Result<Selected, Error> {
        let selected = self.lookup(target, version).ok_or(Error::MissingHost)?;
        if matches!(selected, Selected::Empty) && matches!(policy, Policy::Require) {
            return Err(Error::EmptyAuthority);
        }
        Ok(selected)
    }

    pub(super) fn lookup(self, target: Target, version: Version) -> Option<Selected> {
        match self.0 {
            Received::Authority(host)
                if matches!(target.shape.kind, Kind::Origin | Kind::Asterisk) =>
            {
                return Some(Selected::Host(host));
            }
            Received::Missing if version == Version::Eleven => return None,
            _ => {}
        }
        Some(match target.shape.authority {
            Some(span) => Selected::Target(span),
            None => Selected::Empty,
        })
    }
}

impl Host {
    pub fn parse(value: &[u8]) -> Result<Self, uri::Error> {
        Self::from_trimmed(field::Error::trim_ows(value))
    }

    pub(crate) fn from_trimmed(value: &[u8]) -> Result<Self, uri::Error> {
        if value.is_empty() {
            return Ok(Self::Empty);
        }
        uri::Authority::check(value)?;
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
const _: () = assert!(core::mem::size_of::<Request>() == 3 * size_of::<u32>());
const _: () = assert!(core::mem::size_of::<Operation>() == 1);
const _: () = assert!(core::mem::size_of::<Error>() == 5 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Option<Error>>() == core::mem::size_of::<Error>());
