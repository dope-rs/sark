use std::{borrow::Borrow, convert::Infallible, num::NonZero, ops::Deref};

use crate::http::{
    field::scan::{self, Bytes, Match},
    h1::{
        head::line::{
            Capture, Columns, Cursor, Data, Parts, Progress, Summary, Version, cursor::known,
            error, scan_target,
        },
        target,
    },
    method::Known,
    uri::path,
};
use crate::request::{query::Entries, span};
use o3::buffer::{self, bytes::window::Snapshot, storage, write::Sink};

#[derive(Copy)]
pub struct Request<S, P = Columns>(storage::Line<S, P>);

impl<S: Copy, P: Copy> Clone for Request<S, P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: buffer::raw::Source> Request<S> {
    pub fn parse(source: S) -> Result<Option<Self>, error::Request> {
        Self::parse_with(source, Known::ALL)
    }

    pub fn parse_with(source: S, methods: u8) -> Result<Option<Self>, error::Request> {
        Self::try_route::<Infallible>(source, methods, None)
    }

    pub fn try_route<C: Capture>(
        source: S,
        methods: u8,
        capture: Option<&mut C>,
    ) -> Result<Option<Self>, error::Request> {
        let bytes = source.as_ref();
        let (method, target, first) = match known(bytes) {
            Some((method, target, first)) => (Some(method), target, span::Start::from(first)),
            None => {
                let Some(start) = method_end(bytes)? else {
                    return Ok(None);
                };
                let target = bytes.get(start..).ok_or(error::Request::Syntax)?;
                let first = span::Start::checked(start)
                    .map_err(target::Error::Layout)
                    .map_err(error::Request::Target)?;
                (None, target, first)
            }
        };
        let matched = method.filter(|method| methods & method.bit() != 0);
        let start = first.offset() as usize;
        let (end, mark, route, rest) = match target.strip_prefix(b"/") {
            Some(path) if method != Some(Known::Connect) => {
                let rest = scan::after::<{ scan::PATH }>(path);
                if let [b' ', ..] = rest {
                    let scanned = path.len() - rest.len();
                    let Ok(end) = u32::try_from(start + 1 + scanned) else {
                        let bounds = span::Error::Bounds {
                            start,
                            len: scanned + 1,
                        };
                        let cause = target::Error::Span(target::Operation::Path, bounds);
                        return Err(error::Request::Target(cause));
                    };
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
        let Some(suffix) = rest.first_chunk() else {
            return match rest {
                [_, text @ .., _] if text.contains(&b'\r') => Err(error::Request::Syntax),
                _ => Ok(None),
            };
        };
        let version = version(suffix).ok_or(error::Request::Syntax)?;
        let parts = Parts {
            route,
            version,
            matched,
        };
        bind(source, first, end, mark, parts).map(Some)
    }
}

pub(super) fn bind<S: buffer::raw::Source>(
    source: S,
    first: span::Start,
    end: u32,
    mark: Option<NonZero<u32>>,
    parts: Parts,
) -> Result<Request<S>, error::Request> {
    storage::Line::try_new(source, first.0, end, mark, parts)
        .map(Request)
        .map_err(|rejected| {
            let range = rejected.discard();
            let (start, end) = (range.start(), range.end());
            error::Request::Span(match end.checked_sub(start) {
                Some(len) => span::Error::Bounds { start, len },
                None => span::Error::Order { start, end },
            })
        })
}

fn method_end(bytes: &[u8]) -> Result<Option<usize>, error::Request> {
    let (name, tail) = Bytes::new(bytes).token();
    match tail {
        [b' ', ..] if !name.is_empty() => Ok(Some(name.len() + 1)),
        [] => Ok(None),
        _ => Err(error::Request::Syntax),
    }
}

fn path_error(cause: path::Error) -> error::Request {
    error::Request::Target(target::Error::Path(cause))
}

pub(super) fn version(suffix: &[u8; 11]) -> Option<Version> {
    let [_, version @ .., cr, lf] = suffix;
    if u16::from_ne_bytes([*cr, *lf]) == u16::from_ne_bytes(*b"\r\n") {
        Version::parse(version)
    } else {
        None
    }
}

impl<'a> Request<&'a [u8]> {
    pub(in crate::http::h1::head) fn progress<const CLOSED: bool>(
        bytes: &'a [u8],
    ) -> Result<Progress<Self>, error::Request> {
        match Self::parse(bytes)? {
            Some(request) => Ok(Progress::Complete(request)),
            None if CLOSED => Err(error::Request::Syntax),
            None => {
                let seen = match bytes {
                    [.., b'\r'] => bytes.len() - 1,
                    _ => bytes.len(),
                };
                Ok(Progress::Partial(Cursor::at(seen)))
            }
        }
    }
}

impl<S, P: Data> Deref for Request<S, P> {
    type Target = Parts;

    fn deref(&self) -> &Parts {
        self.0.columns().borrow()
    }
}

impl<S, P> Request<S, P> {
    pub fn owner(&self) -> &S {
        self.0.source()
    }

    pub fn into_source(self) -> S {
        self.0.into_source()
    }
}

impl<S, P: Data> From<&Request<S, P>> for Summary {
    fn from(line: &Request<S, P>) -> Self {
        Self(*line.0.columns().borrow())
    }
}

impl<S, P: Data> Borrow<Columns> for Request<S, P> {
    fn borrow(&self) -> &Columns {
        self.0.columns().borrow()
    }
}

impl<S: buffer::raw::Source, P: Data> Request<S, P> {
    pub fn request(&self) -> Request<&[u8], &Columns> {
        Request(self.0.borrow())
    }

    pub fn end(&self) -> usize {
        self.0.columns().borrow().stop() as usize + 11
    }

    pub fn target_span(&self) -> span::Span {
        self.0.columns().target_span()
    }

    pub fn plan(&self) -> target::Target {
        self.0.columns().plan()
    }

    pub fn method(&self) -> &[u8] {
        self.0.borrow().pair().0
    }

    pub fn target(&self) -> &[u8] {
        self.0.borrow().pair().1
    }

    pub fn path(&self) -> Option<&[u8]> {
        self.plan().route_path(self.as_ref())
    }

    pub fn query(&self) -> Option<Entries<'_, true>> {
        let (rest, start) = self.0.borrow().marked()?;
        Some(Entries::decoded(rest, start))
    }

    pub fn authority(&self) -> Option<&[u8]> {
        self.plan()
            .authority()
            .and_then(|span| span.get(self.as_ref()))
    }

    pub fn try_snapshot<const MAX: usize>(
        &self,
        capacity: NonZero<usize>,
    ) -> Result<Request<Snapshot<MAX>>, storage::AllocError> {
        self.0.borrow().try_snapshot(capacity).map(Request)
    }
}

impl<S: buffer::raw::Source, P> AsRef<[u8]> for Request<S, P> {
    fn as_ref(&self) -> &[u8] {
        self.owner().as_ref()
    }
}

impl<const MAX: usize> Sink for Request<Snapshot<MAX>> {
    type Error = storage::AllocError;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        self.0.write_slice(bytes)
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        self.0.write_slices(slices)
    }
}

impl<S> Borrow<Parts> for Request<S> {
    fn borrow(&self) -> &Parts {
        self.0.columns()
    }
}
