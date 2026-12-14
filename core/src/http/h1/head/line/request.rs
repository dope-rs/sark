use std::{borrow::Borrow, convert::Infallible, num::NonZero, ops::Deref};

use crate::http::{
    h1::head::line::{
        self, Capture, Columns, Cursor, Data, Parsed, Parts, Progress, Summary, error,
    },
    h1::target,
    method::Known,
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
        let Some(prefix) = line::Prefix::parse(source)? else {
            return Ok(None);
        };
        prefix.try_route(methods, capture)
    }
}

pub(super) fn bind<S: buffer::raw::Source>(
    source: S,
    first: span::Start,
    line: Option<Parsed>,
) -> Result<Option<Request<S>>, error::Request> {
    let Some((end, mark, parts)) = line else {
        return Ok(None);
    };
    storage::Line::try_new(source, first.0, end, mark, parts)
        .map(Request)
        .map(Some)
        .map_err(|rejected| {
            let range = rejected.discard();
            let (start, end) = (range.start(), range.end());
            error::Request::Span(match end.checked_sub(start) {
                Some(len) => span::Error::Bounds { start, len },
                None => span::Error::Order { start, end },
            })
        })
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
