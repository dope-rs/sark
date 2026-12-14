mod cursor;
pub mod error;
mod request;
mod version;

pub(super) use cursor::Cursor;
pub use request::Request;

#[derive(Clone, Copy)]
pub struct Literal<'a, const N: usize>(&'a [u8; N]);

impl<'a, const N: usize> Literal<'a, N> {
    pub const fn new(path: &'a [u8; N]) -> Option<Self> {
        let [b'/', suffix @ ..] = path.as_slice() else {
            return None;
        };
        let mut rest = suffix;
        while let [byte, tail @ ..] = rest {
            if *byte == b'?' || !scan::is_query_byte(*byte) {
                return None;
            }
            rest = tail;
        }
        Some(Self(path))
    }
}

pub struct Prefix<S> {
    source: S,
    first: span::Start,
    method: Option<Known>,
}

impl<S: buffer::raw::Source> Prefix<S> {
    pub const fn method(&self) -> Option<Known> {
        self.method
    }

    pub fn target(&self) -> &[u8] {
        &self.source.as_ref()[self.first.offset() as usize..]
    }

    pub fn delimiter<const N: usize>(self, path: Literal<'_, N>) -> Result<Delimiter<S, N>, Self> {
        if self.method != Some(Known::Connect)
            && let Some((literal, rest)) = self.target().split_first_chunk::<N>()
            && literal == path.0
        {
            match rest {
                [b' ', ..] => {
                    let suffix = version(rest);
                    return Ok(Delimiter::Space(Spaced(self, suffix)));
                }
                [b'?', ..] => return Ok(Delimiter::Query(Queried(self))),
                _ => {}
            }
        }
        Err(self)
    }

    pub fn parse(source: S) -> Result<Option<Self>, error::Request> {
        let bytes = source.as_ref();
        let (method, first) = if let Some((method, first)) = cursor::known(bytes) {
            (Some(method), first.into())
        } else {
            let (name, tail) = Bytes::new(bytes).token();
            match tail {
                [b' ', ..] if !name.is_empty() => {
                    let first = span::Start::checked(name.len() + 1)
                        .map_err(target::Error::Layout)
                        .map_err(error::Request::Target)?;
                    (None, first)
                }
                [] => return Ok(None),
                _ => return Err(error::Request::Syntax),
            }
        };
        Ok(Some(Self {
            source,
            first,
            method,
        }))
    }

    pub fn try_route<C: Capture>(
        self,
        methods: u8,
        capture: Option<&mut C>,
    ) -> Result<Option<Request<S>>, error::Request> {
        let line = scan(self.method, self.target(), self.first, methods, capture)?;
        request::bind(self.source, self.first, line)
    }
}

type Parsed = (u32, Option<NonZero<u32>>, Parts);

fn scan<C: Capture>(
    method: Option<Known>,
    target: &[u8],
    first: span::Start,
    methods: u8,
    capture: Option<&mut C>,
) -> Result<Option<Parsed>, error::Request> {
    let matched = method.filter(|method| methods & method.bit() != 0);
    let start = first.offset() as usize;
    let (end, mark, route, rest) = match target.strip_prefix(b"/") {
        Some(path) if method != Some(Known::Connect) => {
            let rest = scan::after::<{ scan::PATH }>(path);
            if let [b' ', ..] = rest {
                let scanned = path.len() - rest.len();
                let end = plain(first, scanned + 1)?;
                (end, None, None, rest)
            } else {
                let (scan, rest) =
                    scan_target::<true, _>(target, rest, start, matched.zip(capture))
                        .map_err(path_error)?;
                if rest.is_empty() {
                    return Ok(None);
                }
                let (end, mark) =
                    target::Target::origin(scan, start).map_err(error::Request::Target)?;
                (end, mark, None, rest)
            }
        }
        _ => {
            let Some(end) = Match::find2(b' ', b'\r', target) else {
                return Ok(None);
            };
            if end.byte() == b'\r' {
                return Err(error::Request::Target(target::Error::InvalidTarget));
            }
            let len = end.start();
            let plan = target::Target::at(method, end.prefix(), start, matched.zip(capture))
                .map_err(error::Request::Target)?;
            let whole = span::Span::checked(start, len).map_err(error::Request::Span)?;
            let mark = match plan.query_span() {
                Some(query) => {
                    Some(NonZero::new(query.start() as u32).ok_or(error::Request::Syntax)?)
                }
                None => None,
            };
            (whole.end() as u32, mark, Some(plan.route()), end.tail())
        }
    };
    version(rest).finish(end, mark, route, matched)
}

pub enum Delimiter<S, const N: usize> {
    Space(Spaced<S, N>),
    Query(Queried<S, N>),
}

pub struct Spaced<S, const N: usize>(Prefix<S>, Suffix);

impl<S: buffer::raw::Source, const N: usize> Spaced<S, N> {
    pub fn matched(self) -> Result<Option<Request<S>>, error::Request> {
        let Self(prefix, suffix) = self;
        let end = plain(prefix.first, N)?;
        let line = suffix.finish(end, None, None, prefix.method)?;
        request::bind(prefix.source, prefix.first, line)
    }
}

pub struct Queried<S, const N: usize>(Prefix<S>);

impl<S: buffer::raw::Source, const N: usize> Queried<S, N> {
    pub fn queried<C: Capture>(
        self,
        capture: Option<&mut C>,
    ) -> Result<Option<Request<S>>, error::Request> {
        let Self(prefix) = self;
        let target = prefix.target();
        let start = prefix.first.offset() as usize;
        let (head, query) = target.split_at(N + 1);
        let capture = prefix
            .method
            .zip(capture)
            .map(|(method, sink)| (method, &head[..N], sink));
        let (scan, rest) =
            scan_query::<true, _>(target.len(), N, query, start, capture).map_err(path_error)?;
        if rest.is_empty() {
            return Ok(None);
        }
        let (end, mark) = target::Target::origin(scan, start).map_err(error::Request::Target)?;
        let line = version(rest).finish(end, mark, None, prefix.method)?;
        request::bind(prefix.source, prefix.first, line)
    }
}

fn plain(first: span::Start, len: usize) -> Result<u32, error::Request> {
    let start = first.offset() as usize;
    let Ok(end) = u32::try_from(start + len) else {
        let bounds = span::Error::Bounds { start, len };
        return Err(error::Request::Target(target::Error::Span(
            target::Operation::Path,
            bounds,
        )));
    };
    Ok(end)
}

fn path_error(cause: path::Error) -> error::Request {
    error::Request::Target(target::Error::Path(cause))
}

enum Suffix {
    Complete(Version),
    Partial,
    Invalid,
}

impl Suffix {
    fn finish(
        self,
        end: u32,
        mark: Option<NonZero<u32>>,
        route: Option<target::Route>,
        matched: Option<Known>,
    ) -> Result<Option<Parsed>, error::Request> {
        let version = match self {
            Self::Complete(version) => version,
            Self::Partial => return Ok(None),
            Self::Invalid => return Err(error::Request::Syntax),
        };
        let parts = Parts {
            route,
            version,
            matched,
        };
        Ok(Some((end, mark, parts)))
    }
}

fn version(rest: &[u8]) -> Suffix {
    let Some([_, version @ .., cr, lf]) = rest.first_chunk::<11>() else {
        return match rest {
            [_, text @ .., _] if text.contains(&b'\r') => Suffix::Invalid,
            _ => Suffix::Partial,
        };
    };
    if u16::from_ne_bytes([*cr, *lf]) != u16::from_ne_bytes(*b"\r\n") {
        return Suffix::Invalid;
    }
    Version::parse(version).map_or(Suffix::Invalid, Suffix::Complete)
}

pub use version::Version;

use core::{borrow::Borrow, convert::Infallible, num::NonZero, ops::Deref};
use o3::buffer::{self, storage};

use crate::http::{
    field::{
        self,
        scan::{self, Bytes, Match},
    },
    h1::target,
    method::Known,
    payload::response::status::Code,
    uri::path,
};
use crate::request::{
    Form, Target,
    query::{Entries, Uri},
    span,
};

pub trait Capture {
    fn query<const LINE: bool>(
        &mut self,
        method: Known,
        path: &[u8],
        entries: &mut Entries<'_, false, Uri<LINE>>,
    );
}

impl Capture for Infallible {
    fn query<const LINE: bool>(
        &mut self,
        _: Known,
        _: &[u8],
        _: &mut Entries<'_, false, Uri<LINE>>,
    ) {
        match *self {}
    }
}

type Scanned<'a> = (path::Plan, &'a [u8]);

pub(in crate::http::h1) fn scan_target<'a, const LINE: bool, C: Capture>(
    target: &'a [u8],
    rest: &'a [u8],
    base: usize,
    capture: Option<(Known, &mut C)>,
) -> Result<Scanned<'a>, path::Error> {
    let rest = path::Scan::new(target).front::<LINE>(rest)?;
    let path = target.len() - rest.len();
    if LINE && rest.first() == Some(&b'%') {
        return Ok((path::Plan::new(path, None), &[]));
    }
    let [b'?', query @ ..] = rest else {
        return Ok((path::Plan::new(path, None), rest));
    };
    let capture = match (capture, target.get(..path)) {
        (Some((method, sink)), Some([])) => Some((method, b"/".as_slice(), sink)),
        (Some((method, sink)), Some(raw @ [b'/', ..])) => Some((method, raw, sink)),
        _ => None,
    };
    scan_query::<LINE, _>(target.len(), path, query, base, capture)
}

fn scan_query<'a, const LINE: bool, C: Capture>(
    len: usize,
    path: usize,
    query: &'a [u8],
    base: usize,
    capture: Option<(Known, &[u8], &mut C)>,
) -> Result<Scanned<'a>, path::Error> {
    let start = NonZero::<usize>::MIN.saturating_add(path);
    let mut entries = Uri::<LINE>::entries(query, base + start.get());
    if let Some((method, raw, sink)) = capture {
        sink.query(method, raw, &mut entries);
    }
    let rest = entries.finish().map_err(|cause| cause.relative(base))?;
    let plan = path::Plan::new(len - rest.len(), Some(start));
    if LINE && (rest.is_empty() || rest.first() == Some(&b'%')) {
        return Ok((plan, &[]));
    }
    Ok((plan, rest))
}

#[derive(Clone, Copy)]
pub(super) enum Progress<T> {
    Complete(T),
    Partial(Cursor),
}

#[derive(Clone, Copy)]
pub struct Parts {
    route: Option<target::Route>,
    version: Version,
    matched: Option<Known>,
}

type Columns = storage::Columns<Parts, { span::MAX_START }>;

pub trait Data: Borrow<Columns> {
    fn packed(&self, form: Form) -> Target {
        let line = self.borrow();
        Target::from_checked(form, span::Start(line.first()), line.stop())
    }

    fn target_span(&self) -> span::Span {
        let line = self.borrow();
        span::Start(line.first()).to(line.stop())
    }

    fn plan(&self) -> target::Target {
        let line = self.borrow();
        let mark = line.mark();
        let query = mark.map(|start| {
            span::Span::from_start(line.stop() - start.get()).shifted_to(start.saturating_add(1))
        });
        if let Some(route) = line.route {
            return route.target(query);
        }
        let first = span::Start(line.first());
        let end = mark.map_or(line.stop(), |at| first.offset().max(at.get() - 1));
        target::Target::from_parts(first.to(end), query)
    }

    fn version(&self) -> Version {
        self.borrow().version
    }
}

impl<P: Borrow<Columns>> Data for P {}

#[derive(Clone, Copy)]
pub struct Summary(Columns);

impl Deref for Summary {
    type Target = Parts;

    fn deref(&self) -> &Parts {
        &self.0
    }
}

impl Borrow<Columns> for Summary {
    fn borrow(&self) -> &Columns {
        &self.0
    }
}

impl Parts {
    pub const fn version(&self) -> Version {
        self.version
    }

    pub const fn matched(&self) -> Option<Known> {
        self.matched
    }
}

impl<S> From<Request<S>> for Parts {
    fn from(owner: Request<S>) -> Self {
        *owner
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Status {
    pub(super) version: Version,
    pub(super) code: Code,
}

#[derive(Clone, Copy)]
pub struct Response<'a> {
    reason: &'a [u8],
    pub(super) status: Status,
}

impl Response<'_> {
    pub fn parse(bytes: &[u8]) -> Result<Option<Response<'_>>, error::Response> {
        Self::progress::<false>(bytes).map(|progress| match progress {
            Progress::Complete(response) => Some(response),
            Progress::Partial(_) => None,
        })
    }

    pub(super) fn progress<const CLOSED: bool>(
        bytes: &[u8],
    ) -> Result<Progress<Response<'_>>, error::Response> {
        let line = if CLOSED {
            bytes
                .split_last_chunk::<2>()
                .ok_or(error::Response::Syntax)?
                .0
        } else {
            let Some(end) = Match::find(b'\r', bytes) else {
                return Ok(Progress::Partial(Cursor::at(bytes.len())));
            };
            match end.suffix().first() {
                None => return Ok(Progress::Partial(Cursor::at(end.start()))),
                Some(b'\n') => end.prefix(),
                Some(_) => return Err(error::Response::Syntax),
            }
        };
        parse_response(line).map(Progress::Complete)
    }
}

impl<'a> Response<'a> {
    pub const fn version(&self) -> Version {
        self.status.version
    }

    pub const fn status(&self) -> Code {
        self.status.code
    }

    pub fn reason(&self) -> &'a [u8] {
        self.reason
    }

    pub const fn end(&self) -> usize {
        self.reason.len() + 15
    }
}

fn parse_response(line: &[u8]) -> Result<Response<'_>, error::Response> {
    let Some((version, [b' ', a, b, c, b' ', reason @ ..])) = line.split_first_chunk::<8>() else {
        return Err(error::Response::Syntax);
    };
    let version = Version::parse(version).ok_or(error::Response::Syntax)?;
    let [a, b, c] = [a, b, c].map(|digit| digit.wrapping_sub(b'0'));
    if a > 9 || b > 9 || c > 9 || !reason.iter().copied().all(field::Error::is_text) {
        return Err(error::Response::Syntax);
    }
    let status = u16::from(a) * 100 + u16::from(b) * 10 + u16::from(c);
    let status = Code::from_u16(status).map_err(error::Response::Status)?;
    Ok(Response {
        reason,
        status: Status {
            version,
            code: status,
        },
    })
}

const _: () = assert!(core::mem::size_of::<Request<&[u8]>>() <= 10 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Response<'_>>() <= 3 * core::mem::size_of::<usize>());
