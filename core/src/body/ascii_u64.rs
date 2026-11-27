use core::{convert::Infallible, ops::ControlFlow};

use sark_http::{field::text::{Ascii, IntError}, owner::handoff, request::body};

use super::{Codec, Policy, admit};

#[derive(Debug)]
pub struct AsciiU64 {
    value: Result<u64, IntError>,
}

#[derive(Clone, Copy, Debug)]
pub struct Ready {
    value: Result<u64, IntError>,
}

impl AsciiU64 {
    pub const fn new() -> Self { Self { value: Err(IntError::Empty) } }

    pub fn push(&mut self, fragment: &[u8]) {
        self.value = Ascii::new(fragment).extend_u64(self.value);
    }

    pub(in crate::body) fn into_ready(self) -> Ready { Ready { value: self.value } }
}

impl Default for AsciiU64 {
    fn default() -> Self { Self::new() }
}

impl Ready {
    pub fn into_result(self) -> Result<u64, IntError> { self.value }
}

impl Policy for AsciiU64 {
    type Codec<'d> = Self;
    type Ready<'a, 'd> = Ready where 'd: 'a;
    type Deferred<'d> = Infallible;
    type Handoff<'a, 'd> = Infallible where 'd: 'a;
    type FreshError = Infallible;
    const RETENTION: admit::Retention = admit::Retention::Discarded;

    fn fresh<'a, 'd: 'a>(_: body::Ref<'a, 'd>, scan: Self, _: usize)
        -> Result<ControlFlow<Ready, Ready>, Infallible>
    {
        Ok(ControlFlow::Continue(scan.into_ready()))
    }

    fn borrow<'a, 'd: 'a>(value: &'a Ready) -> Ready { *value }
    fn input<'a, 'd: 'a>(_: &'a Ready) -> handoff::Slot<'a, 'd, (), Infallible> { handoff::Slot::ready(None) }
    fn into_body<'d, F>(_: <Self::Codec<'d> as Codec<'d>>::Output, selected: &Self::Deferred<'d>) -> crate::manifold::Content<'d, F> { match *selected {} }
    fn empty_at<'a, 'd: 'a>(_: &'a [u8]) -> Ready { Self::new().into_ready() }
    fn reject_fresh(error: &Infallible) -> crate::route::Reject { match *error {} }
}
