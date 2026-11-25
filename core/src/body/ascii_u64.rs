use core::{convert::Infallible, ops::ControlFlow};

use o3::{buffer::{resident, segments::{self, Shape}}, mem::Rejected};
use sark_http::{field::text::{Ascii, IntError}, request::body};

use super::{Policy, admit};

#[derive(Debug)]
pub struct AsciiU64 {
    value: Result<u64, IntError>,
}

#[derive(Clone, Copy, Debug)]
pub struct Ready {
    value: Result<u64, IntError>,
}

impl AsciiU64 {
    pub const fn new() -> Self {
        Self {
            value: Err(IntError::Empty),
        }
    }

    pub fn push(&mut self, fragment: &[u8]) {
        self.value = Ascii::new(fragment).extend_u64(self.value);
    }

    pub fn finish(self, _: admit::Track<admit::Finished>) -> Ready {
        Ready { value: self.value }
    }
}

impl Default for AsciiU64 {
    fn default() -> Self { Self::new() }
}

impl super::Fragments for AsciiU64 {
    const READ: bool = true;
    fn push(&mut self, bytes: &[u8]) { AsciiU64::push(self, bytes); }
}

impl Policy for AsciiU64 {
    type Decoder = Self;
    type State<'d> = Self;
    type Stored<'d> = ();
    type Owned<'d, S: body::Source<'d>> = Infallible;
    type Borrowed<'d, S: body::Source<'d>> = Ready;
    type Ready<'a, 'd> = Ready where 'd: 'a;
    type Received<'d> = Ready;
    type Receiving<'d, D: super::receive::Data<'d>> = super::receive::Scalar;

    const RETENTION: admit::Retention = admit::Retention::Discarded;

    fn store<'d>(decoder: Self, source: Shape<resident::Shared<'d>>) -> Self {
        drop(source);
        decoder
    }

    fn into_parts<'d>(state: Self::State<'d>) -> (Self::Decoder, Self::Stored<'d>) { (state, ()) }

    fn state_body<'a, 'd: 'a>(_: &'a Self) -> body::Ref<'a, 'd> {
        body::Ref::discarded(0)
    }

    fn append<'d>(
        _: &mut Self, source: Shape<resident::Shared<'d>>,
    ) -> Result<(), Rejected<Shape<resident::Shared<'d>>, segments::assembly::Error>> {
        drop(source);
        Ok(())
    }

    fn complete<'d, S: body::Source<'d>>(
        decoder: Self, source: super::Body<S>,
    ) -> Result<ControlFlow<Infallible, Ready>, Rejected<super::Body<S>, body::Error>> {
        drop(source);
        Ok(ControlFlow::Continue(Ready { value: decoder.value }))
    }

    fn borrowed<'a, 'd: 'a, S: body::Source<'d> + 'a>(value: &'a Ready) -> Ready {
        *value
    }

    fn owned<'a, 'd: 'a, S: body::Source<'d> + 'a>(value: &'a Infallible) -> Ready {
        match *value {}
    }

    fn owned_body<'a, 'd: 'a, S: body::Source<'d> + 'a>(
        value: &'a Infallible,
    ) -> body::Ref<'a, 'd> {
        match *value {}
    }

    fn into_body<'d, S: body::Source<'d>>(value: Infallible) -> crate::manifold::Content<'d> {
        match value {}
    }

    fn received<'d>(
        input: Self::Received<'d>,
    ) -> Result<ControlFlow<Infallible, Ready>, Rejected<Self::Received<'d>, body::Error>> {
        Ok(ControlFlow::Continue(input))
    }

    fn empty_at<'a, 'd: 'a>(_: &'a [u8]) -> Ready {
        Ready { value: Err(IntError::Empty) }
    }

    fn empty<'d>(done: admit::Track<admit::Finished>) -> Result<Self::Received<'d>, super::Error> {
        Ok(Self::new().finish(done))
    }
}

impl Ready {
    pub fn into_result(self) -> Result<u64, IntError> {
        self.value
    }
}
