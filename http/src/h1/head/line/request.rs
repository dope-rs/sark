use std::{borrow::Borrow, convert::Infallible, num::NonZero, ops::Deref};

use crate::{
    field::scan::{self, Bytes, Match},
    h1::{
        head::line::{
            Capture, Cursor, Parts, Progress, Version, cursor::known, error, scan_target, sealed,
        },
        target,
    },
    method::Known,
    request::{
        query::{Entries, Uri},
        span,
    },
    uri::path,
};
use o3::buffer::{self, View, bytes::window::Snapshot, storage, write::Sink};


#[derive(Clone, Copy)]
pub struct Request<S, P = Parts> {
    pub(super) source: S,
    pub(super) parts: P,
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
            Some((method, target, first)) => (Some(method), target, NonZero::<u32>::from(first)),
            None => {
                let Some(start) = method_end(bytes)? else {
                    return Ok(None);
                };
                let target = bytes.get(start..).ok_or(error::Request::Syntax)?;
                let first = u32::try_from(start).map_err(|_cause| error::Request::Syntax)?;
                (None, target, NonZero::<u32>::MIN.saturating_add(first))
            }
        };
        let matched = method.filter(|method| methods & method.bit() != 0);
        let start = first.get() as usize - 1;
        let (end, plan, rest) = match target.strip_prefix(b"/") {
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
                    (end, None, rest)
                } else {
                    let (scan, rest) =
                        scan_target::<true, _>(target, rest, start, matched.zip(capture))
                            .map_err(path_error)?;
                    if rest.is_empty() {
                        return Ok(None);
                    }
                    let (whole, plan) =
                        target::Target::origin(scan, start).map_err(error::Request::Target)?;
                    (whole.end() as u32, plan, rest)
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
                (whole.end() as u32, Some(plan), end.tail())
            }
        };
        let Some(suffix) = rest.first_chunk() else {
            let tail = rest.get(1..).unwrap_or_default();
            return match tail.iter().position(|&byte| byte == b'\r') {
                Some(at) if at + 1 != tail.len() => Err(error::Request::Syntax),
                _ => Ok(None),
            };
        };
        let version = version(suffix).ok_or(error::Request::Syntax)?;
        let parts = Parts {
            first,
            end,
            plan,
            version,
            matched,
        };
        Ok(Some(Self { source, parts }))
    }

    pub fn matched(source: S, method: Known, path: usize) -> Option<Self> {
        let first = NonZero::<u32>::MIN.saturating_add(method.as_str().len() as u32 + 1);
        let end = u32::try_from(path).ok()?.checked_add(first.get() - 1)?;
        let suffix = source.as_ref().get(end as usize..)?.first_chunk::<11>()?;
        let [b' ', ..] = suffix else {
            return None;
        };
        let version = version(suffix)?;
        Some(Self {
            source,
            parts: Parts {
                first,
                end,
                plan: None,
                version,
                matched: Some(method),
            },
        })
    }

    pub fn queried<C: Capture>(
        source: S,
        method: Known,
        path: usize,
        capture: Option<&mut C>,
    ) -> Option<Self> {
        let first = NonZero::<u32>::MIN.saturating_add(method.as_str().len() as u32 + 1);
        let start = first.get() as usize - 1;
        let target = source.as_ref().get(start..)?;
        let (route, rest) = target.split_at_checked(path)?;
        let [b'?', query @ ..] = rest else {
            return None;
        };
        let from = NonZero::<usize>::MIN.saturating_add(path);
        let mut entries = Uri::<true>::entries(query, start + from.get());
        if let Some(capture) = capture {
            capture.query(method, route, &mut entries);
        }
        let rest = entries.finish().ok()?;
        let scan = path::Plan::new(target.len() - rest.len(), Some(from));
        let (whole, plan) = target::Target::origin(scan, start).ok()?;
        let version = version(rest.first_chunk()?)?;
        Some(Self {
            source,
            parts: Parts {
                first,
                end: whole.end() as u32,
                plan,
                version,
                matched: Some(method),
            },
        })
    }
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
    pub(in crate::h1::head) fn progress<const CLOSED: bool>(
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

impl<S, P: Borrow<Parts>> Deref for Request<S, P> {
    type Target = Parts;

    fn deref(&self) -> &Parts {
        self.parts.borrow()
    }
}

impl<S, P> Request<S, P> {
    pub fn owner(&self) -> &S {
        &self.source
    }

    pub fn into_source(self) -> S {
        self.source
    }
}

impl<S: buffer::raw::Source, P: Borrow<Parts>> Request<S, P> {
    pub fn request(&self) -> Request<&[u8], &Parts> {
        Request {
            source: self.source.as_ref(),
            parts: self.parts.borrow(),
        }
    }

    pub fn method(&self) -> &[u8] {
        sealed::parts(self).0
    }

    pub fn target(&self) -> &[u8] {
        sealed::parts(self).1
    }

    pub fn path(&self) -> Option<&[u8]> {
        self.plan().route_path(self.source.as_ref())
    }

    pub fn query(&self) -> Option<Entries<'_, true>> {
        let (rest, start) = sealed::query(self)?;
        Some(Entries::decoded(rest, start))
    }

    pub fn authority(&self) -> Option<&[u8]> {
        self.plan()
            .authority()
            .and_then(|span| span.get(self.source.as_ref()))
    }

    pub fn try_snapshot<const MAX: usize>(
        &self,
        capacity: NonZero<usize>,
    ) -> Result<Request<Snapshot<MAX>>, storage::AllocError> {
        let source = Snapshot::try_copy(self.source.as_ref(), capacity)?;
        Ok(Request {
            source,
            parts: **self,
        })
    }
}

impl<const MAX: usize> Request<Snapshot<MAX>> {
    pub fn view(&self) -> View<'_, Snapshot<MAX>> {
        View::new(&self.source)
    }
}

impl<S: buffer::raw::Source, P> AsRef<[u8]> for Request<S, P> {
    fn as_ref(&self) -> &[u8] {
        self.source.as_ref()
    }
}

impl<const MAX: usize> Sink for Request<Snapshot<MAX>> {
    type Error = storage::AllocError;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        self.source.write_slice(bytes)
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        self.source.write_slices(slices)
    }
}

// SAFETY: the private Snapshot retains the exact initialized source; shared access
// preserves its prefix, and every write::Sink operation only appends.
unsafe impl<const MAX: usize> buffer::raw::Source for Request<Snapshot<MAX>> {}

impl<S> Borrow<Parts> for Request<S> {
    fn borrow(&self) -> &Parts {
        &self.parts
    }
}

impl<S: buffer::raw::Source, P: Borrow<Parts>, const MAX: usize>
    TryFrom<(&Request<S, P>, NonZero<usize>)> for Request<Snapshot<MAX>>
{
    type Error = storage::AllocError;

    fn try_from((line, capacity): (&Request<S, P>, NonZero<usize>)) -> Result<Self, Self::Error> {
        Ok(Self {
            source: Snapshot::try_copy(sealed::prefix(line), capacity)?,
            parts: **line,
        })
    }
}
