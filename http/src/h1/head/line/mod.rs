mod cursor;
pub mod error;
mod request;
mod version;

pub(in crate::h1::head) use cursor::Cursor;
pub use request::Request;

#[derive(Clone, Copy)]
pub struct Literal<'a>(&'a [u8]);

impl<'a> Literal<'a> {
    pub const fn new(path: &'a str) -> Option<Self> {
        let [b'/', suffix @ ..] = path.as_bytes() else {
            return None;
        };
        let mut rest = suffix;
        while let [byte, tail @ ..] = rest {
            if *byte == b'?' || !scan::is_query_byte(*byte) {
                return None;
            }
            rest = tail;
        }
        Some(Self(path.as_bytes()))
    }
}

pub struct Prefix<S> {
    source: S,
    first: NonZero<u8>,
    method: Known,
}

impl<S: buffer::raw::Source> Prefix<S> {
    pub fn new(source: S) -> Option<Self> {
        let (method, _, first) = cursor::known(source.as_ref())?;
        if method == Known::Connect {
            return None;
        }
        Some(Self {
            source,
            first,
            method,
        })
    }

    pub const fn method(&self) -> Known {
        self.method
    }

    pub fn target(&self) -> &[u8] {
        &self.source.as_ref()[self.start()..]
    }

    fn start(&self) -> usize {
        usize::from(self.first.get())
    }

    fn bind(self, end: u32, mark: Option<NonZero<u32>>, version: Version) -> Option<Request<S>> {
        let parts = Parts {
            route: None,
            version,
            matched: Some(self.method),
        };
        request::bind(self.source, self.first.into(), end, mark, parts).ok()
    }

    pub fn delimiter(self, path: Literal<'_>) -> Result<Delimiter<S>, Self> {
        let Some(rest) = self.target().strip_prefix(path.0) else {
            return Err(self);
        };
        match rest {
            [b' ', ..] => {
                let at = self.start() + path.0.len();
                Ok(Delimiter::Space(Spaced(self, at)))
            }
            [b'?', ..] => Ok(Delimiter::Query(Queried(self, path.0.len()))),
            _ => Err(self),
        }
    }
}

pub enum Delimiter<S> {
    Space(Spaced<S>),
    Query(Queried<S>),
}

pub struct Spaced<S>(Prefix<S>, usize);

pub struct Queried<S>(Prefix<S>, usize);

impl<S: buffer::raw::Source> Spaced<S> {
    pub fn matched(self) -> Option<Request<S>> {
        let Self(prefix, end) = self;
        let end = u32::try_from(end).ok()?;
        let suffix = prefix.source.as_ref().get(end as usize..)?.first_chunk()?;
        let version = request::version(suffix)?;
        prefix.bind(end, None, version)
    }
}

impl<S: buffer::raw::Source> Queried<S> {
    pub fn queried<C: Capture>(self, capture: Option<&mut C>) -> Option<Request<S>> {
        let Self(prefix, path) = self;
        let start = prefix.start();
        let target = prefix.target();
        let (route, rest) = target.split_at(path);
        let from = NonZero::<usize>::MIN.saturating_add(path);
        let mut entries = Uri::<true>::entries(&rest[1..], start + from.get());
        if let Some(capture) = capture {
            capture.query(prefix.method, route, &mut entries);
        }
        let rest = entries.finish().ok()?;
        let scan = path::Plan::new(target.len() - rest.len(), Some(from));
        let (end, mark) = target::Target::origin(scan, start).ok()?;
        let version = request::version(rest.first_chunk()?)?;
        prefix.bind(end, mark, version)
    }
}

pub use version::Version;

use core::{borrow::Borrow, convert::Infallible, num::NonZero, ops::Deref};
use o3::buffer::{self, storage};

use crate::{
    field::{
        self,
        scan::{self, Match},
    },
    h1::target,
    method::Known,
    payload::response::status::Code,
    request::{
        Form, Target,
        query::{Entries, Uri},
        span,
    },
    uri::path,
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

pub(in crate::h1) fn scan_target<'a, const LINE: bool, C: Capture>(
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
    let start = NonZero::<usize>::MIN.saturating_add(path);
    let mut entries = Uri::<LINE>::entries(query, base + start.get());
    if let Some((method, capture)) = capture {
        match target.get(..path) {
            Some([]) => capture.query(method, b"/", &mut entries),
            Some(path @ [b'/', ..]) => capture.query(method, path, &mut entries),
            _ => {}
        }
    }
    let rest = entries.finish().map_err(|cause| cause.relative(base))?;
    let plan = path::Plan::new(target.len() - rest.len(), Some(start));
    if LINE && (rest.is_empty() || rest.first() == Some(&b'%')) {
        return Ok((plan, &[]));
    }
    Ok((plan, rest))
}

#[derive(Clone, Copy)]
pub(in crate::h1::head) enum Progress<T> {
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
pub(in crate::h1::head) struct Status {
    pub(in crate::h1::head) version: Version,
    pub(in crate::h1::head) code: Code,
}

#[derive(Clone, Copy)]
pub struct Response<'a> {
    reason: &'a [u8],
    pub(in crate::h1::head) status: Status,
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
