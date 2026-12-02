mod cursor;
pub mod error;
mod version;
use std::{borrow::Borrow, num::NonZero};

pub(in crate::h1::head) use cursor::Cursor;
use o3::buffer::{bytes::window::Snapshot, storage};
pub use version::Version;

use crate::{
    field::{self, scan::Match},
    h1::target,
    method,
    payload::response::status::Code,
    request::span,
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
    end: usize,
    version: Version,
    status: Code,
}

pub fn try_partial(bytes: &[u8]) -> Result<(), error::Request> {
    Cursor::pending(bytes)?;
    Ok(())
}

impl<S: o3::buffer::raw::Source> Request<S> {
    pub fn parse(source: S) -> Result<Option<Self>, error::Request> {
        Self::parse_with(source, method::Known::ALL)
    }

    pub fn parse_with(source: S, methods: u8) -> Result<Option<Self>, error::Request> {
        let bytes = source.as_ref();
        let Some((mend, matched)) = parse_method(bytes, methods)? else {
            return Ok(None);
        };
        let Some(start) = mend.checked_add(1) else {
            return Ok(None);
        };
        let Some(tail) = bytes.get(start..) else {
            return Ok(None);
        };
        let Some(method) = bytes.get(..mend) else {
            return Ok(None);
        };
        let Some((len, plan)) =
            target::Target::parse_prefix(method, tail, start).map_err(error::Request::Target)?
        else {
            return Ok(None);
        };
        let target = match span::Span::checked(start, len) {
            Ok(target) => target,
            Err(cause) => return Err(error::Request::Span(cause)),
        };
        let Some(off) = target.end().checked_add(1) else {
            return Ok(None);
        };
        let Some(suffix) = bytes.get(off..off + 10) else {
            return Ok(None);
        };
        let Some(version) = Version::parse(suffix) else {
            return Err(error::Request::Syntax);
        };
        if suffix[8] != b'\r' || suffix[9] != b'\n' {
            return Err(error::Request::Syntax);
        }
        Ok(Some(Request {
            source,
            parts: Parts {
                target,
                plan,
                version,
                matched,
            },
        }))
    }
}

impl<'a> Request<&'a [u8]> {
    pub(in crate::h1::head) fn progress(bytes: &'a [u8]) -> Result<Progress<Self>, error::Request> {
        match Self::parse(bytes)? {
            Some(request) => Ok(Progress::Complete(request)),
            None => Cursor::pending(bytes).map(Progress::Partial),
        }
    }
}

fn parse_method(
    bytes: &[u8],
    methods: u8,
) -> Result<Option<(usize, Option<method::Known>)>, error::Request> {
    if let Some(known) = parse_known(bytes, methods) {
        return Ok(Some((known.0, Some(known.1))));
    }
    let Some(end) = Match::find2(b' ', b'\r', bytes) else {
        return Ok(None);
    };
    if end.start() == 0
        || end.byte() == b'\r'
        || !end.prefix().iter().copied().all(field::Error::is_name_byte)
    {
        return Err(error::Request::Syntax);
    }
    Ok(Some((end.start(), None)))
}

fn parse_known(bytes: &[u8], methods: u8) -> Option<(usize, method::Known)> {
    use method::Known;

    if methods & Known::Get.bit() != 0 && bytes.starts_with(b"GET ") {
        Some((3, Known::Get))
    } else if methods & Known::Post.bit() != 0 && bytes.starts_with(b"POST ") {
        Some((4, Known::Post))
    } else if methods & Known::Put.bit() != 0 && bytes.starts_with(b"PUT ") {
        Some((3, Known::Put))
    } else if methods & Known::Patch.bit() != 0 && bytes.starts_with(b"PATCH ") {
        Some((5, Known::Patch))
    } else if methods & Known::Delete.bit() != 0 && bytes.starts_with(b"DELETE ") {
        Some((6, Known::Delete))
    } else if methods & Known::Head.bit() != 0 && bytes.starts_with(b"HEAD ") {
        Some((4, Known::Head))
    } else if methods & Known::Options.bit() != 0 && bytes.starts_with(b"OPTIONS ") {
        Some((7, Known::Options))
    } else if methods & Known::Connect.bit() != 0 && bytes.starts_with(b"CONNECT ") {
        Some((7, Known::Connect))
    } else {
        None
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

impl<S: o3::buffer::raw::Source, P: Borrow<Parts>> Request<S, P> {
    pub(crate) fn source(&self) -> &[u8] {
        self.source.as_ref()
    }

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
        let target = self.parts.borrow().target;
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

    pub fn metadata(&self) -> &Parts {
        self.parts.borrow()
    }

    pub fn target_span(&self) -> span::Span {
        self.parts.borrow().target
    }

    pub fn version(&self) -> Version {
        self.parts.borrow().version
    }

    pub fn end(&self) -> usize {
        self.parts.borrow().target.end() + 11
    }

    pub fn matched(&self) -> Option<method::Known> {
        self.parts.borrow().matched
    }

    pub fn plan(&self) -> target::Target {
        self.parts.borrow().plan
    }

    pub fn path(&self) -> Option<&[u8]> {
        self.parts.borrow().plan.route_path(self.source.as_ref())
    }

    pub fn query(&self) -> Option<crate::request::query::Entries<'_, true>> {
        crate::request::query::Entries::line(self)
    }

    pub fn authority(&self) -> Option<&[u8]> {
        self.parts
            .borrow()
            .plan
            .authority()
            .and_then(|span| span.get(self.source.as_ref()))
    }

    /// Retains this exact input and line proof in one append-only allocation.
    pub fn try_line_snapshot<const MAX: usize>(
        &self,
        capacity: NonZero<usize>,
    ) -> Result<Request<Snapshot<MAX>>, storage::AllocError> {
        // SAFETY: Request's private constructor admitted the complete version
        // and CRLF through end() in this exact immutable source.
        let line = unsafe { self.source.as_ref().get_unchecked(..self.end()) };
        let source = Snapshot::try_copy(line, capacity)?;
        Ok(Request {
            source,
            parts: *self.metadata(),
        })
    }

    pub fn try_snapshot<const MAX: usize>(
        &self,
        capacity: NonZero<usize>,
    ) -> Result<Request<Snapshot<MAX>>, storage::AllocError> {
        let source = Snapshot::try_copy(self.source.as_ref(), capacity)?;
        Ok(Request {
            source,
            parts: *self.metadata(),
        })
    }
}

impl<const MAX: usize> Request<Snapshot<MAX>> {
    pub fn try_parse(
        source: Snapshot<MAX>,
        methods: u8,
    ) -> Result<
        std::ops::ControlFlow<Snapshot<MAX>, Self>,
        o3::mem::Rejected<Snapshot<MAX>, error::Request>,
    > {
        let parts = match Request::parse_with(source.as_ref(), methods) {
            Ok(Some(request)) => request.parts,
            Ok(None) => return Ok(std::ops::ControlFlow::Break(source)),
            Err(error) => return Err(o3::mem::Rejected::new(source, error)),
        };
        Ok(std::ops::ControlFlow::Continue(Self { source, parts }))
    }

    pub fn view(&self) -> o3::buffer::View<'_, Snapshot<MAX>> {
        o3::buffer::View::new(&self.source)
    }
}

impl<S: o3::buffer::raw::Source, P> AsRef<[u8]> for Request<S, P> {
    fn as_ref(&self) -> &[u8] {
        self.source.as_ref()
    }
}

impl<const MAX: usize> o3::buffer::write::Sink for Request<Snapshot<MAX>> {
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
unsafe impl<const MAX: usize> o3::buffer::raw::Source for Request<Snapshot<MAX>> {}

impl<S> Borrow<Parts> for Request<S> {
    fn borrow(&self) -> &Parts {
        &self.parts
    }
}

impl<S> From<Request<S>> for Parts {
    fn from(owner: Request<S>) -> Self {
        let Request { source, parts } = owner;
        drop(source);
        parts
    }
}

impl<S: o3::buffer::raw::Source, P: Borrow<Parts>> From<(&Request<S, P>, NonZero<usize>)>
    for Parts
{
    fn from((line, _): (&Request<S, P>, NonZero<usize>)) -> Self {
        *line.metadata()
    }
}

impl<S: o3::buffer::raw::Source, P: Borrow<Parts>, const MAX: usize>
    TryFrom<(&Request<S, P>, NonZero<usize>)> for Request<Snapshot<MAX>>
{
    type Error = storage::AllocError;

    fn try_from((line, capacity): (&Request<S, P>, NonZero<usize>)) -> Result<Self, Self::Error> {
        line.try_line_snapshot(capacity)
    }
}

impl Response<'_> {
    pub fn parse(bytes: &[u8]) -> Result<Option<Response<'_>>, error::Response> {
        Self::progress(bytes).map(|progress| match progress {
            Progress::Complete(response) => Some(response),
            Progress::Partial(_) => None,
        })
    }

    pub(in crate::h1::head) fn progress(
        bytes: &[u8],
    ) -> Result<Progress<Response<'_>>, error::Response> {
        let Some(end) = Match::find(b'\r', bytes) else {
            return Ok(Progress::Partial(Cursor::at(bytes.len())));
        };
        let Some(next) = end.suffix().first() else {
            return Ok(Progress::Partial(Cursor::at(end.start())));
        };
        if *next != b'\n' {
            return Err(error::Response::Syntax);
        }
        parse_response(end.prefix(), end.start()).map(Progress::Complete)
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
        self.end
    }
}

fn parse_response(line: &[u8], end: usize) -> Result<Response<'_>, error::Response> {
    let version = Version::parse(line).ok_or(error::Response::Syntax)?;
    if line.get(8) != Some(&b' ') || line.get(12) != Some(&b' ') {
        return Err(error::Response::Syntax);
    }
    let digits = line.get(9..12).ok_or(error::Response::Syntax)?;
    let text = line.get(13..).ok_or(error::Response::Syntax)?;
    if !digits.iter().all(u8::is_ascii_digit)
        || !text.iter().copied().all(crate::field::Error::is_text)
    {
        return Err(error::Response::Syntax);
    }
    let status = u16::from(digits[0] - b'0') * 100
        + u16::from(digits[1] - b'0') * 10
        + u16::from(digits[2] - b'0');
    let status = Code::from_u16(status).map_err(error::Response::Status)?;
    let end = end.checked_add(2).ok_or(error::Response::Syntax)?;
    Ok(Response {
        reason: text,
        end,
        version,
        status,
    })
}

const _: () = assert!(core::mem::size_of::<Request<&[u8]>>() <= 10 * core::mem::size_of::<usize>());
const _: () = assert!(core::mem::size_of::<Response<'_>>() <= 4 * core::mem::size_of::<usize>());
