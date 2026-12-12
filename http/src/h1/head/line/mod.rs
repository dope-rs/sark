mod cursor;
pub mod error;
mod request;
mod sealed;
mod version;

pub(in crate::h1::head) use cursor::Cursor;
pub use request::Request;
pub use version::Version;

use core::{borrow::Borrow, convert::Infallible, num::NonZero};
use o3::buffer;

use crate::{
    field::{self, scan::Match},
    h1::target,
    method::Known,
    payload::response::status::Code,
    request::{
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
    first: NonZero<u32>,
    end: u32,
    plan: Option<target::Target>,
    version: Version,
    matched: Option<Known>,
}

impl Parts {
    pub const fn target_span(&self) -> span::Span {
        span::Span::from_start(self.end - (self.first.get() - 1)).shifted_to(self.first)
    }

    pub const fn plan(&self) -> target::Target {
        target::Target::from_parts(self.target_span(), self.plan)
    }

    pub const fn version(&self) -> Version {
        self.version
    }

    pub const fn matched(&self) -> Option<Known> {
        self.matched
    }

    pub const fn end(&self) -> usize {
        self.end as usize + 11
    }
}

impl<S> From<Request<S>> for Parts {
    fn from(owner: Request<S>) -> Self {
        *owner.borrow()
    }
}

impl<S: buffer::raw::Source, P: Borrow<Parts>> From<(&Request<S, P>, NonZero<usize>)> for Parts {
    fn from((line, _): (&Request<S, P>, NonZero<usize>)) -> Self {
        **line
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
