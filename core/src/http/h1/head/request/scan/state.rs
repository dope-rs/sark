use core::convert::Infallible;

use o3::{
    buffer::{self, write},
    mem::Rejected,
};
use scan::Progress;
use write::CopyError;

use crate::http::h1::head::{
    Limit, ParseError, field,
    line::Request,
    request::{Parts, Plan, plan::Start, scan},
    state,
};

/// Append-only input and progress toward a head with a nonempty effective authority.
pub struct State<S> {
    source: S,
    inner: state::State<Plan>,
}

impl<S> State<S> {
    pub const fn new(source: S, limit: Limit) -> Self {
        Self {
            source,
            inner: state::State::new((), limit),
        }
    }
}

impl<'a> State<&'a [u8]> {
    pub fn field<E>(&mut self) -> Result<Option<field::Entry<'a>>, ParseError<E>> {
        let mut source = self.source;
        self.inner.read(&mut source)
    }
}

impl<S: buffer::raw::Source> State<S> {
    /// Continues with fields using the line proof retained by this exact input.
    pub fn try_line(
        source: Request<S>,
        limit: Limit,
    ) -> Result<Self, Rejected<Request<S>, ParseError<Infallible>>> {
        let end = source.end();
        if end > limit.bytes() {
            let error = ParseError::too_large(end, limit.bytes());
            return Err(Rejected::new(source, error));
        }
        let start = match Start::from(source.request()) {
            Ok(start) => start,
            Err(error) => return Err(Rejected::new(source, ParseError::Boundary(error))),
        };
        Ok(Self {
            source: source.into_source(),
            inner: state::State::fields(start, limit),
        })
    }

    /// Copies the exact retained prefix without parsing any byte again.
    pub fn try_copy<D>(&self, target: D) -> Result<State<D>, (D, CopyError<D::Error>)>
    where
        D: buffer::raw::Source + write::Sink,
    {
        let target = write::Sink::try_copy(target, self.source.as_ref())?;
        Ok(State {
            source: target,
            inner: self.inner.clone(),
        })
    }

    pub fn read<E>(&mut self) -> Result<Option<field::Entry<'_>>, ParseError<E>> {
        self.inner.read(&mut self.source.as_ref())
    }

    pub fn finish(self) -> Progress<S> {
        match self.inner.parts() {
            Some(head) => Progress::Complete(Parts::new(self.source, head)),
            None => Progress::More(self),
        }
    }
}

impl<S: buffer::raw::Source> AsRef<[u8]> for State<S> {
    fn as_ref(&self) -> &[u8] {
        self.source.as_ref()
    }
}

impl<S: write::Sink> State<S> {
    pub fn try_extend(&mut self, bytes: &[u8]) -> Result<(), S::Error> {
        self.source.write_slice(bytes)
    }
}

const _: () = assert!(core::mem::size_of::<State<()>>() <= 144);
