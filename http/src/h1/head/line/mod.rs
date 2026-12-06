mod cursor;
pub mod error;
mod version;
use std::{
    borrow::Borrow,
    num::NonZero,
    ops::{ControlFlow, Deref},
};

pub(in crate::h1::head) use cursor::Cursor;
use o3::{
    buffer::{self, View, bytes::window::Snapshot, storage, write::Sink},
    mem::Rejected,
};
pub use version::Version;

use crate::{
    field::{self, scan::Match},
    h1::target,
    method,
    payload::response::status::Code,
    request::{query::Entries, span},
    uri::path,
};

#[derive(Clone, Copy)]
pub(in crate::h1::head) enum Progress<T> {
    Complete(T),
    Partial(Cursor),
}

#[derive(Clone, Copy)]
pub struct Parts {
    target: span::Span,
    plan: target::Target,
    version: Version,
    matched: Option<method::Known>,
}

impl Parts {
    pub const fn target_span(&self) -> span::Span {
        self.target
    }

    pub const fn plan(&self) -> target::Target {
        self.plan
    }

    pub const fn version(&self) -> Version {
        self.version
    }

    pub const fn matched(&self) -> Option<method::Known> {
        self.matched
    }

    pub const fn end(&self) -> usize {
        self.target.end() + 11
    }
}

#[derive(Clone, Copy)]
pub struct Request<S, P = Parts> {
    source: S,
    parts: P,
}

#[derive(Clone, Copy)]
pub struct Response<'a> {
    reason: &'a [u8],
    version: Version,
    status: Code,
}

impl<S: buffer::raw::Source> Request<S> {
    pub fn parse(source: S) -> Result<Option<Self>, error::Request> {
        Self::parse_with(source, method::Known::ALL)
    }

    pub fn parse_with(source: S, methods: u8) -> Result<Option<Self>, error::Request> {
        match Self::try_parse(source, methods) {
            Ok(ControlFlow::Continue(request)) => Ok(Some(request)),
            Ok(ControlFlow::Break(_)) => Ok(None),
            Err(rejected) => Err(rejected.discard()),
        }
    }

    pub fn try_parse(
        source: S,
        methods: u8,
    ) -> Result<ControlFlow<S, Self>, Rejected<S, error::Request>> {
        use method::Known::{Connect, Delete, Get, Head, Options, Patch, Post, Put};

        let bytes = source.as_ref();
        let prefix = if methods & Get.bit() != 0
            && let Some(tail) = bytes.strip_prefix(b"GET ")
        {
            Some((Get, tail))
        } else if methods & Post.bit() != 0
            && let Some(tail) = bytes.strip_prefix(b"POST ")
        {
            Some((Post, tail))
        } else if methods & Put.bit() != 0
            && let Some(tail) = bytes.strip_prefix(b"PUT ")
        {
            Some((Put, tail))
        } else if methods & Patch.bit() != 0
            && let Some(tail) = bytes.strip_prefix(b"PATCH ")
        {
            Some((Patch, tail))
        } else if methods & Delete.bit() != 0
            && let Some(tail) = bytes.strip_prefix(b"DELETE ")
        {
            Some((Delete, tail))
        } else if methods & Head.bit() != 0
            && let Some(tail) = bytes.strip_prefix(b"HEAD ")
        {
            Some((Head, tail))
        } else if methods & Options.bit() != 0
            && let Some(tail) = bytes.strip_prefix(b"OPTIONS ")
        {
            Some((Options, tail))
        } else if methods & Connect.bit() != 0
            && let Some(tail) = bytes.strip_prefix(b"CONNECT ")
        {
            Some((Connect, tail))
        } else {
            None
        };
        let (method, tail, matched) = if let Some((known, tail)) = prefix {
            (Some(known), tail, Some(known))
        } else {
            let Some(end) = Match::find2(b' ', b'\r', bytes) else {
                return Ok(ControlFlow::Break(source));
            };
            let method = end.prefix();
            if end.byte() != b' ' || field::Error::name(method).is_err() {
                return Err(Rejected::new(source, error::Request::Syntax));
            }
            (target::Target::method(method), end.suffix(), None)
        };
        let start = bytes.len() - tail.len();
        let (len, ranges, shape);
        let cause = 'target: {
            if tail.first() == Some(&b'/') && method != Some(Connect) {
                let scan = match path::Scan::new(tail).prefix() {
                    path::Outcome::Complete(scan) => scan,
                    path::Outcome::Incomplete => return Ok(ControlFlow::Break(source)),
                    path::Outcome::Invalid(cause) => break 'target target::Error::Path(cause),
                };
                len = scan.end();
                ranges = match target::Ranges::try_new(scan, start) {
                    Ok(ranges) => ranges,
                    Err(cause) => break 'target cause,
                };
                shape = target::Shape::ORIGIN;
            } else {
                let Some(end) = Match::find2(b' ', b'\r', tail) else {
                    return Ok(ControlFlow::Break(source));
                };
                if end.byte() == b'\r' {
                    break 'target target::Error::InvalidTarget;
                }
                len = end.start();
                target::Target { ranges, shape } =
                    match target::Target::at(method, end.prefix(), start) {
                        Ok(target) => target,
                        Err(cause) => break 'target cause,
                    };
            }
            let target = match span::Span::checked(start, len) {
                Ok(target) => target,
                Err(cause) => return Err(Rejected::new(source, error::Request::Span(cause))),
            };
            let Some(suffix) = tail.get(len + 1..).and_then(<[u8]>::first_chunk::<10>) else {
                return Ok(ControlFlow::Break(source));
            };
            let version = match suffix {
                [version @ .., b'\r', b'\n'] => Version::parse(version),
                _ => None,
            };
            let Some(version) = version else {
                return Err(Rejected::new(source, error::Request::Syntax));
            };
            return Ok(ControlFlow::Continue(Self {
                source,
                parts: Parts {
                    target,
                    plan: target::Target { ranges, shape },
                    version,
                    matched,
                },
            }));
        };
        Err(Rejected::new(source, error::Request::Target(cause)))
    }
}

impl<'a> Request<&'a [u8]> {
    pub fn try_partial(bytes: &[u8]) -> Result<(), error::Request> {
        Cursor::pending(bytes)?;
        Ok(())
    }

    pub(in crate::h1::head) fn progress<const CLOSED: bool>(
        bytes: &'a [u8],
    ) -> Result<Progress<Self>, error::Request> {
        match Self::try_parse(bytes, method::Known::ALL) {
            Ok(ControlFlow::Continue(request)) => Ok(Progress::Complete(request)),
            Ok(ControlFlow::Break(_)) if CLOSED => Err(error::Request::Syntax),
            Ok(ControlFlow::Break(bytes)) => Cursor::pending(bytes).map(Progress::Partial),
            Err(rejected) => Err(rejected.discard()),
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
        self.parts().0
    }

    pub fn target(&self) -> &[u8] {
        self.parts().1
    }

    fn parts(&self) -> (&[u8], &[u8]) {
        let target = self.target;
        let source = self.source.as_ref();
        // SAFETY: Request's private constructors admit a nonempty method, its
        // space, the target, and the following version in this exact source.
        // Snapshot requests retain these parts only with their unchanged source prefix;
        // snapshots copy that prefix. Both ranges remain within this loan.
        unsafe {
            (
                source.get_unchecked(..target.start() - 1),
                source.get_unchecked(target.start()..target.end()),
            )
        }
    }

    pub fn path(&self) -> Option<&[u8]> {
        self.plan.route_path(self.source.as_ref())
    }

    pub fn query(&self) -> Option<Entries<'_, true>> {
        let span = self.plan.query_span()?;
        // SAFETY: the line and its snapshots retain the admitted range in this exact source.
        let rest = unsafe { self.as_ref().get_unchecked(span.start()..span.end()) };
        Some(Entries::decoded(rest, span.start()))
    }

    pub fn authority(&self) -> Option<&[u8]> {
        self.plan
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

impl<S> From<Request<S>> for Parts {
    fn from(owner: Request<S>) -> Self {
        owner.parts
    }
}

impl<S: buffer::raw::Source, P: Borrow<Parts>> From<(&Request<S, P>, NonZero<usize>)> for Parts {
    fn from((line, _): (&Request<S, P>, NonZero<usize>)) -> Self {
        **line
    }
}

impl<S: buffer::raw::Source, P: Borrow<Parts>, const MAX: usize>
    TryFrom<(&Request<S, P>, NonZero<usize>)> for Request<Snapshot<MAX>>
{
    type Error = storage::AllocError;

    fn try_from((line, capacity): (&Request<S, P>, NonZero<usize>)) -> Result<Self, Self::Error> {
        // SAFETY: this immutable source contains the complete admitted line through its CRLF.
        let prefix = unsafe { line.as_ref().get_unchecked(..line.end()) };
        Ok(Self {
            source: Snapshot::try_copy(prefix, capacity)?,
            parts: **line,
        })
    }
}

impl Response<'_> {
    pub fn parse(bytes: &[u8]) -> Result<Option<Response<'_>>, error::Response> {
        Self::progress::<false>(bytes).map(|progress| match progress {
            Progress::Complete(response) => Some(response),
            Progress::Partial(_) => None,
        })
    }

    pub(in crate::h1::head) fn progress<const CLOSED: bool>(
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
        self.version
    }

    pub const fn status(&self) -> Code {
        self.status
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
        version,
        status,
    })
}

const _: () = assert!(core::mem::size_of::<Request<&[u8]>>() <= 10 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Response<'_>>() <= 3 * core::mem::size_of::<usize>());
