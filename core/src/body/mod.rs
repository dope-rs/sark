use core::{convert::Infallible, fmt::Debug, num::NonZero, ops::ControlFlow};

use o3::{buffer::{resident, segments::Source}, mem::Rejected};
use sark_http::{owner::handoff::{self, stage}, payload::owned, request::body};

pub mod admit;
pub mod ascii_u64;
pub mod credit;
pub mod flow;
pub mod ingress;
pub mod stream;

pub use ascii_u64::AsciiU64;
pub use flow::{PushError, Receiving};
pub use stream::{Buffered, Codec, Intake};

pub const DEFAULT_MAX_REQUEST_CHUNKS: usize = 4 * 1024;
pub const DEFAULT_MAX_CONNECTION_CHUNKS: usize = 16 * 1024;
pub const DEFAULT_BUILD_STEP_BUDGET: NonZero<usize> = NonZero::<usize>::MIN.saturating_add(4 * 1024 - 1);

mod sealed {
    pub trait Policy {}
    impl Policy for super::Contiguous {}
    impl Policy for super::Segmented {}
    impl Policy for super::Discarded {}
    impl Policy for super::AsciiU64 {}
}

pub trait Policy: sealed::Policy {
    type Codec<'d>: Buffered<'d>;
    type Ready<'a, 'd>: Copy where 'd: 'a;
    type Deferred<'d>;
    type Handoff<'a, 'd>: stage::Body<'a, 'd, Deferred = Self::Deferred<'d>> where 'd: 'a;
    type FreshError: Debug;

    const RETENTION: admit::Retention;

    fn fresh<'a, 'd: 'a>(
        value: body::Ref<'a, 'd>,
        scan: <Self::Codec<'d> as Codec<'d>>::Scan,
        len: usize,
    ) -> Result<ControlFlow<<Self::Codec<'d> as Codec<'d>>::Output, Self::Ready<'a, 'd>>, Self::FreshError>;

    fn borrow<'a, 'd: 'a>(value: &'a <Self::Codec<'d> as Codec<'d>>::Output) -> Self::Ready<'a, 'd>;
    fn input<'a, 'd: 'a>(value: &'a <Self::Codec<'d> as Codec<'d>>::Output) -> handoff::Slot<'a, 'd, (), Self::Handoff<'a, 'd>>;
    fn into_body<'d, F>(value: <Self::Codec<'d> as Codec<'d>>::Output, selected: &Self::Deferred<'d>) -> crate::manifold::Content<'d, F>;
    fn empty_at<'a, 'd: 'a>(origin: &'a [u8]) -> Self::Ready<'a, 'd>;
    fn reject_fresh(error: &Self::FreshError) -> crate::route::Reject;
}

pub enum Contiguous {}
pub enum Discarded {}
pub enum Segmented {}

impl Policy for Contiguous {
    type Codec<'d> = Self;
    type Ready<'a, 'd> = body::View<'a, 'd> where 'd: 'a;
    type Deferred<'d> = ();
    type Handoff<'a, 'd> = body::Retained<'a, 'd> where 'd: 'a;
    type FreshError = owned::Error;
    const RETENTION: admit::Retention = admit::Retention::Retained;

    fn fresh<'a, 'd: 'a>(value: body::Ref<'a, 'd>, _: (), _: usize)
        -> Result<ControlFlow<resident::Shared<'d>, body::View<'a, 'd>>, owned::Error>
    {
        if let Some(bytes) = value.as_slice() {
            return Ok(ControlFlow::Continue(body::View::Slice(bytes)));
        }
        let owner = value.try_copy()?;
        Ok(ControlFlow::Break(resident::Shared::from(owner)))
    }

    fn borrow<'a, 'd: 'a>(value: &'a resident::Shared<'d>) -> body::View<'a, 'd> {
        body::View::Resident(value)
    }

    fn input<'a, 'd: 'a>(value: &'a resident::Shared<'d>) -> handoff::Slot<'a, 'd> {
        handoff::Slot::retained(body::Retained::Resident(value))
    }

    fn into_body<'d, F>(value: <Self::Codec<'d> as Codec<'d>>::Output, _: &Self::Deferred<'d>) -> crate::manifold::Content<'d, F> {
        crate::manifold::Content::Retained(Source::from(value))
    }

    fn empty_at<'a, 'd: 'a>(origin: &'a [u8]) -> body::View<'a, 'd> {
        body::View::Slice(&origin[..0])
    }

    fn reject_fresh(_: &owned::Error) -> crate::route::Reject {
        crate::route::Reject::Unavailable
    }
}

impl Policy for Segmented {
    type Codec<'d> = Self;
    type Ready<'a, 'd> = body::Ref<'a, 'd> where 'd: 'a;
    type Deferred<'d> = ();
    type Handoff<'a, 'd> = body::Retained<'a, 'd> where 'd: 'a;
    type FreshError = Infallible;
    const RETENTION: admit::Retention = admit::Retention::Retained;

    fn fresh<'a, 'd: 'a>(value: body::Ref<'a, 'd>, _: (), _: usize)
        -> Result<ControlFlow<Source<'d>, body::Ref<'a, 'd>>, Infallible>
    {
        Ok(ControlFlow::Continue(value))
    }

    fn borrow<'a, 'd: 'a>(value: &'a Source<'d>) -> body::Ref<'a, 'd> { body::Ref::from(value) }

    fn input<'a, 'd: 'a>(value: &'a Source<'d>) -> handoff::Slot<'a, 'd> {
        handoff::Slot::retained(body::Retained::Segments(value))
    }

    fn into_body<'d, F>(value: <Self::Codec<'d> as Codec<'d>>::Output, _: &Self::Deferred<'d>) -> crate::manifold::Content<'d, F> {
        crate::manifold::Content::Retained(value)
    }

    fn empty_at<'a, 'd: 'a>(origin: &'a [u8]) -> body::Ref<'a, 'd> {
        body::Ref::from_slice(&origin[..0])
    }

    fn reject_fresh(error: &Infallible) -> crate::route::Reject { match *error {} }
}

impl Policy for Discarded {
    type Codec<'d> = ();
    type Ready<'a, 'd> = Len where 'd: 'a;
    type Deferred<'d> = Infallible;
    type Handoff<'a, 'd> = Infallible where 'd: 'a;
    type FreshError = Infallible;
    const RETENTION: admit::Retention = admit::Retention::Discarded;

    fn fresh<'a, 'd: 'a>(_: body::Ref<'a, 'd>, _: (), len: usize)
        -> Result<ControlFlow<Len, Len>, Infallible>
    {
        Ok(ControlFlow::Continue(Len(len)))
    }

    fn borrow<'a, 'd: 'a>(value: &'a Len) -> Len { *value }
    fn input<'a, 'd: 'a>(_: &'a Len) -> handoff::Slot<'a, 'd, (), Infallible> { handoff::Slot::ready(None) }
    fn into_body<'d, F>(_: <Self::Codec<'d> as Codec<'d>>::Output, selected: &Self::Deferred<'d>) -> crate::manifold::Content<'d, F> { match *selected {} }
    fn empty_at<'a, 'd: 'a>(_: &'a [u8]) -> Len { Len(0) }
    fn reject_fresh(error: &Infallible) -> crate::route::Reject { match *error {} }
}

#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Len(usize);

impl<'req, 'd> From<Len> for body::Ref<'req, 'd> {
    fn from(length: Len) -> Self { Self::discarded(length.0) }
}

pub struct Body<'d, C: Codec<'d> = Segmented, A = <C as Codec<'d>>::Parts> {
    source: Source<'d>,
    len: usize,
    scan: C::Scan,
    parts: A,
}

impl<'d, C: Codec<'d>, A> Body<'d, C, A> {
    pub const fn len(&self) -> usize { self.len }
    pub const fn is_empty(&self) -> bool { self.len == 0 }
}

impl<'d, C: Codec<'d>> Body<'d, C> {
    pub fn try_new<B: admit::Extent>(
        proof: admit::Track<admit::Finished, B>, source: Source<'d>,
    ) -> Result<Self, Rejected<(admit::Track<admit::Finished, B>, Source<'d>), Error>> {
        let len = proof.len();
        if let Err(error) = proof.try_storage(source.len()) {
            return Err(Rejected::new((proof, source), error));
        }
        let parts = C::source_parts(&source);
        Ok(Self { source, len, scan: C::Scan::default(), parts })
    }

    pub fn retained(&self) -> credit::Amount { C::measure(&self.source, &self.parts) }
}

impl<'d, C: Buffered<'d>> Body<'d, C> {
    pub fn complete(self) -> Result<C::Output, Rejected<Self, C::Error>> {
        C::complete(self)
    }
}

impl<'d> Body<'d, Segmented> {
    pub fn into_source(self) -> Source<'d> { self.source }
    pub fn into_parts(self) -> (Source<'d>, usize) { (self.source, self.len) }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    TooLarge { actual: usize, limit: usize },
    LengthMismatch { actual: usize, declared: usize },
    Overflow { current: usize, added: usize },
    InputFinished,
    SegmentMismatch,
    Credit(credit::Error),
}
