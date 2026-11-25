use core::{convert::Infallible, num::NonZero, ops::ControlFlow};

use o3::{buffer::{resident, segments::{self, Shape}}, mem::{slot, Rejected}};
use sark_http::request::body;

pub mod admit;
pub mod ascii_u64;
pub mod buffered;
pub mod credit;
pub mod flow;
pub mod ingress;
pub mod receive;
pub mod stream;

pub use ascii_u64::AsciiU64;

pub const DEFAULT_MAX_REQUEST_CHUNKS: usize = 4 * 1024;
pub const DEFAULT_MAX_CONNECTION_CHUNKS: usize = 16 * 1024;
pub const DEFAULT_BUILD_STEP_BUDGET: NonZero<usize> =
    NonZero::<usize>::MIN.saturating_add(4 * 1024 - 1);

pub trait Fragments {
    const READ: bool;
    fn push(&mut self, bytes: &[u8]);
}

impl Fragments for () {
    const READ: bool = false;
    fn push(&mut self, _: &[u8]) {}
}

impl<T: o3::buffer::raw::Segment> Fragments for o3::buffer::segments::Shape<T> {
    const READ: bool = false;
    fn push(&mut self, _: &[u8]) {}
}

pub trait Policy {
    type Decoder: Default + Fragments;
    type State<'d>: Fragments;
    type Stored<'d>: sark_http::request::body::Source<'d> + 'd;
    type Owned<'d, S: sark_http::request::body::Source<'d>>;
    type Borrowed<'d, S: sark_http::request::body::Source<'d>>;
    type Ready<'body, 'd> where 'd: 'body;
    type Received<'d>;
    type Receiving<'d, D: receive::Data<'d>>:
        receive::raw::Receive<'d, D, Output = Self::Received<'d>>;

    const RETENTION: admit::Retention;

    fn store<'d>(
        decoder: Self::Decoder,
        source: o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>,
    ) -> Self::State<'d>;

    fn into_parts<'d>(state: Self::State<'d>) -> (Self::Decoder, Self::Stored<'d>);
    fn state_body<'a, 'd: 'a>(state: &'a Self::State<'d>) -> sark_http::request::body::Ref<'a, 'd>;

    fn append<'d>(
        state: &mut Self::State<'d>,
        source: o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>,
    ) -> Result<(), o3::mem::Rejected<
        o3::buffer::segments::Shape<o3::buffer::resident::Shared<'d>>,
        o3::buffer::segments::assembly::Error,
    >>;

    fn complete<'d, S: sark_http::request::body::Source<'d>>(
        decoder: Self::Decoder,
        source: Body<S>,
    ) -> Result<
        core::ops::ControlFlow<Self::Owned<'d, S>, Self::Borrowed<'d, S>>,
        o3::mem::Rejected<Body<S>, sark_http::request::body::Error>,
    >;

    fn borrowed<'a, 'd: 'a, S: sark_http::request::body::Source<'d> + 'a>(
        value: &'a Self::Borrowed<'d, S>,
    ) -> Self::Ready<'a, 'd>;

    fn owned<'a, 'd: 'a, S: sark_http::request::body::Source<'d> + 'a>(
        value: &'a Self::Owned<'d, S>,
    ) -> Self::Ready<'a, 'd>;

    fn owned_body<'a, 'd: 'a, S: sark_http::request::body::Source<'d> + 'a>(
        value: &'a Self::Owned<'d, S>,
    ) -> sark_http::request::body::Ref<'a, 'd>;

    fn into_body<'d, S: sark_http::request::body::Source<'d>>(
        value: Self::Owned<'d, S>,
    ) -> crate::manifold::Content<'d>;

    fn received<'d>(
        input: Self::Received<'d>,
    ) -> Result<
        core::ops::ControlFlow<
            Self::Owned<'d, Self::Stored<'d>>,
            Self::Borrowed<'d, Self::Stored<'d>>,
        >,
        o3::mem::Rejected<Self::Received<'d>, sark_http::request::body::Error>,
    >;

    fn empty_at<'a, 'd: 'a>(origin: &'a [u8]) -> Self::Ready<'a, 'd>;
    fn empty<'d>(done: admit::Track<admit::Finished>) -> Result<Self::Received<'d>, Error>;
}

pub enum Contiguous {}
pub enum Discarded {}
pub enum Segmented {}

impl Policy for Contiguous {
    type Decoder = ();
    type State<'d> = Shape<resident::Shared<'d>>;
    type Stored<'d> = Shape<resident::Shared<'d>>;
    type Owned<'d, S: body::Source<'d>> = S::Contiguous;
    type Borrowed<'d, S: body::Source<'d>> = S::Slice;
    type Ready<'a, 'd> = body::View<'a, 'd> where 'd: 'a;
    type Received<'d> = Body<Shape<resident::Shared<'d>>>;
    type Receiving<'d, D: receive::Data<'d>> = buffered::State<D::Storage>;

    const RETENTION: admit::Retention = admit::Retention::Retained;

    fn store<'d>((): (), source: Shape<resident::Shared<'d>>) -> Self::State<'d> {
        source
    }

    fn into_parts<'d>(state: Self::State<'d>) -> ((), Self::Stored<'d>) {
        ((), state)
    }

    fn state_body<'a, 'd: 'a>(state: &'a Self::State<'d>) -> body::Ref<'a, 'd> {
        body::Ref::from(state)
    }

    fn append<'d>(
        state: &mut Self::State<'d>,
        source: Shape<resident::Shared<'d>>,
    ) -> Result<(), Rejected<Shape<resident::Shared<'d>>, segments::assembly::Error>> {
        state.try_append(source)
    }

    fn complete<'d, S: body::Source<'d>>(
        (): (), input: Body<S>,
    ) -> Result<ControlFlow<Self::Owned<'d, S>, Self::Borrowed<'d, S>>, Rejected<Body<S>, body::Error>> {
        let Body { source, len } = input;
        source.try_contiguous().map_err(|failure| {
            let (source, error) = failure.into_parts();
            Rejected::new(Body { source, len }, error)
        })
    }

    fn borrowed<'a, 'd: 'a, S: body::Source<'d> + 'a>(
        value: &'a Self::Borrowed<'d, S>,
    ) -> Self::Ready<'a, 'd> {
        S::slice(value)
    }

    fn owned<'a, 'd: 'a, S: body::Source<'d> + 'a>(
        value: &'a Self::Owned<'d, S>,
    ) -> Self::Ready<'a, 'd> {
        S::contiguous(value)
    }

    fn owned_body<'a, 'd: 'a, S: body::Source<'d> + 'a>(
        value: &'a Self::Owned<'d, S>,
    ) -> body::Ref<'a, 'd> {
        S::contiguous(value).into()
    }

    fn into_body<'d, S: body::Source<'d>>(value: Self::Owned<'d, S>) -> crate::manifold::Content<'d> {
        crate::manifold::Content::Left(crate::manifold::Bytes::Retained(S::into_contiguous(value)))
    }

    fn received<'d>(
        input: Self::Received<'d>,
    ) -> Result<
        ControlFlow<Self::Owned<'d, Self::Stored<'d>>, Self::Borrowed<'d, Self::Stored<'d>>>,
        Rejected<Self::Received<'d>, body::Error>,
    > {
        Self::complete((), input)
    }

    fn empty_at<'a, 'd: 'a>(origin: &'a [u8]) -> Self::Ready<'a, 'd> {
        body::View::Slice(&origin[..0])
    }

    fn empty<'d>(done: admit::Track<admit::Finished>) -> Result<Self::Received<'d>, Error> {
        Body::try_new(done, Shape::Empty).map_err(|failure| failure.discard())
    }
}
impl Policy for Segmented {
    type Decoder = ();
    type State<'d> = Shape<resident::Shared<'d>>;
    type Stored<'d> = Shape<resident::Shared<'d>>;
    type Owned<'d, S: body::Source<'d>> = S::Owned;
    type Borrowed<'d, S: body::Source<'d>> = S::Borrowed;
    type Ready<'a, 'd> = body::Ref<'a, 'd> where 'd: 'a;
    type Received<'d> = Body<Shape<resident::Shared<'d>>>;
    type Receiving<'d, D: receive::Data<'d>> = buffered::State<D::Storage>;

    const RETENTION: admit::Retention = admit::Retention::Retained;

    fn store<'d>((): (), source: Shape<resident::Shared<'d>>) -> Self::State<'d> {
        source
    }

    fn into_parts<'d>(state: Self::State<'d>) -> ((), Self::Stored<'d>) {
        ((), state)
    }

    fn state_body<'a, 'd: 'a>(state: &'a Self::State<'d>) -> body::Ref<'a, 'd> {
        body::Ref::from(state)
    }

    fn append<'d>(
        state: &mut Self::State<'d>,
        source: Shape<resident::Shared<'d>>,
    ) -> Result<(), Rejected<Shape<resident::Shared<'d>>, segments::assembly::Error>> {
        state.try_append(source)
    }

    fn complete<'d, S: body::Source<'d>>(
        (): (), input: Body<S>,
    ) -> Result<ControlFlow<Self::Owned<'d, S>, Self::Borrowed<'d, S>>, Rejected<Body<S>, body::Error>> {
        Ok(input.source.into_segments())
    }

    fn borrowed<'a, 'd: 'a, S: body::Source<'d> + 'a>(
        value: &'a Self::Borrowed<'d, S>,
    ) -> Self::Ready<'a, 'd> {
        body::Source::body(value)
    }

    fn owned<'a, 'd: 'a, S: body::Source<'d> + 'a>(
        value: &'a Self::Owned<'d, S>,
    ) -> Self::Ready<'a, 'd> {
        body::Source::body(value)
    }

    fn owned_body<'a, 'd: 'a, S: body::Source<'d> + 'a>(
        value: &'a Self::Owned<'d, S>,
    ) -> body::Ref<'a, 'd> {
        body::Source::body(value)
    }

    fn into_body<'d, S: body::Source<'d>>(value: Self::Owned<'d, S>) -> crate::manifold::Content<'d> {
        match S::into_owned(value) {
            Shape::Empty => crate::manifold::Content::Left(crate::manifold::Bytes::Fixed(
                sark_http::payload::fixed::Body::new(&[]),
            )),
            Shape::One(owner) => crate::manifold::Content::Left(
                crate::manifold::Bytes::Retained(owner.into_storage()),
            ),
            Shape::Many(owner) => crate::manifold::Content::Right(owner.into()),
        }
    }

    fn received<'d>(
        input: Self::Received<'d>,
    ) -> Result<
        ControlFlow<Self::Owned<'d, Self::Stored<'d>>, Self::Borrowed<'d, Self::Stored<'d>>>,
        Rejected<Self::Received<'d>, body::Error>,
    > {
        Self::complete((), input)
    }

    fn empty_at<'a, 'd: 'a>(origin: &'a [u8]) -> Self::Ready<'a, 'd> {
        body::Ref::from_slice(&origin[..0])
    }

    fn empty<'d>(done: admit::Track<admit::Finished>) -> Result<Self::Received<'d>, Error> {
        Body::try_new(done, Shape::Empty).map_err(|failure| failure.discard())
    }
}
impl Policy for Discarded {
    type Decoder = ();
    type State<'d> = ();
    type Stored<'d> = ();
    type Owned<'d, S: body::Source<'d>> = Infallible;
    type Borrowed<'d, S: body::Source<'d>> = Len;
    type Ready<'a, 'd> = Len where 'd: 'a;
    type Received<'d> = Body<()>;
    type Receiving<'d, D: receive::Data<'d>> = admit::Track<crate::manifold::stream::Boundary>;

    const RETENTION: admit::Retention = admit::Retention::Discarded;

    fn store<'d>((): (), source: Shape<resident::Shared<'d>>) -> Self::State<'d> {
        drop(source);
    }

    fn into_parts<'d>(state: Self::State<'d>) -> ((), Self::Stored<'d>) {
        ((), state)
    }

    fn state_body<'a, 'd: 'a>(state: &'a Self::State<'d>) -> body::Ref<'a, 'd> {
        let () = state;
        body::Ref::discarded(0)
    }

    fn append<'d>(
        state: &mut Self::State<'d>,
        source: Shape<resident::Shared<'d>>,
    ) -> Result<(), Rejected<Shape<resident::Shared<'d>>, segments::assembly::Error>> {
        let () = state;
        drop(source);
        Ok(())
    }

    fn complete<'d, S: body::Source<'d>>(
        (): (), input: Body<S>,
    ) -> Result<ControlFlow<Self::Owned<'d, S>, Self::Borrowed<'d, S>>, Rejected<Body<S>, body::Error>> {
        let Body { source, len } = input;
        drop(source);
        Ok(ControlFlow::Continue(Len(len)))
    }

    fn borrowed<'a, 'd: 'a, S: body::Source<'d> + 'a>(
        value: &'a Self::Borrowed<'d, S>,
    ) -> Self::Ready<'a, 'd> {
        *value
    }

    fn owned<'a, 'd: 'a, S: body::Source<'d> + 'a>(
        value: &'a Self::Owned<'d, S>,
    ) -> Self::Ready<'a, 'd> {
        match *value {}
    }

    fn owned_body<'a, 'd: 'a, S: body::Source<'d> + 'a>(
        value: &'a Self::Owned<'d, S>,
    ) -> body::Ref<'a, 'd> {
        match *value {}
    }

    fn into_body<'d, S: body::Source<'d>>(value: Self::Owned<'d, S>) -> crate::manifold::Content<'d> {
        match value {}
    }

    fn received<'d>(
        input: Self::Received<'d>,
    ) -> Result<
        ControlFlow<Self::Owned<'d, Self::Stored<'d>>, Self::Borrowed<'d, Self::Stored<'d>>>,
        Rejected<Self::Received<'d>, body::Error>,
    > {
        Self::complete((), input)
    }

    fn empty_at<'a, 'd: 'a>(origin: &'a [u8]) -> Self::Ready<'a, 'd> {
        let _ = origin;
        Len(0)
    }

    fn empty<'d>(done: admit::Track<admit::Finished>) -> Result<Self::Received<'d>, Error> {
        Body::try_new(done, ()).map_err(|failure| failure.discard())
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Len(usize);

impl<'req, 'd> From<Len> for body::Ref<'req, 'd> {
    fn from(length: Len) -> Self {
        Self::discarded(length.0)
    }
}

/// Completed logical payload coupled to its transport storage.
#[derive(Debug)]
pub struct Body<S> {
    source: S,
    len: usize,
}

impl<S> Body<S> {
    pub fn try_new<'d>(
        proof: admit::Track<admit::Finished>,
        source: S,
    ) -> Result<Self, Rejected<(admit::Track<admit::Finished>, S), Error>>
    where
        S: body::Source<'d>,
    {
        let len = proof.len();
        let seen = source.body().len();
        if let Err(error) = proof.try_storage(seen) {
            return Err(Rejected::new((proof, source), error));
        }
        Ok(Self { source, len })
    }

    pub const fn len(&self) -> usize {
        self.len
    }

    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn into_source(self) -> S {
        self.source
    }

    pub fn into_parts(self) -> (S, usize) {
        (self.source, self.len)
    }
}

const _: () = assert!(core::mem::size_of::<Len>() == core::mem::size_of::<usize>());

pub enum Step<P, E> {
    NeedInput { released: credit::Amount },
    Pending { released: credit::Amount },
    Ready { output: P, released: credit::Amount },
    Failed { error: E, released: credit::Amount },
}

pub enum BuildOutcome<K, B, E> {
    Idle,
    Pending,
    Ready { key: K, build: B },
    Failed { key: K, error: E },
}

#[repr(transparent)]
pub struct Ready<T, const ADMITTED: bool = false>(pub(in crate::body) T);

pub trait Build<'d>: Sized {
    type Output;
    type StepError: core::fmt::Debug;

    fn reject(error: Self::StepError) -> crate::route::Reject;

    fn max_body(&self) -> usize;
    fn try_discard(&mut self, bytes: usize) -> Result<(), Error>;
    fn try_end(&mut self) -> Result<(), Error>;
    fn try_exact(&mut self, len: usize) -> Result<(), Error>;

    fn try_step<'a, O: credit::Origin, E: credit::Evidence>(
        loan: credit::Loan<&'a mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        budget: NonZero<usize>,
    ) -> stream::Drive<credit::Loan<&'a mut Self, O>, Self::StepError>;

    fn try_admit<'a, O: credit::Origin, E: credit::Evidence>(
        ready: Ready<credit::Loan<&'a mut Self, O>>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: E,
    ) -> Result<Ready<&'a mut Self, true>, (credit::Loan<&'a mut Self, O>, E, Error)>;

    fn into_output(ready: Ready<slot::Occupied<'_, Self>, true>) -> Self::Output;
    fn drop_ready(ready: Ready<slot::Occupied<'_, Self>, true>);

    fn cancel<O: credit::Origin, E: credit::Evidence>(
        loan: credit::Loan<slot::Occupied<'_, Self>, O>,
        event: E,
    );

    fn abandon<O: credit::Origin, E: credit::Evidence>(
        loan: credit::Loan<slot::Occupied<'_, Self>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: E,
    ) -> Result<(), credit::Error>;
}

pub trait Push<'d, D>: Build<'d> {
    type Error;

    fn reject_push(error: Self::Error) -> crate::route::Reject;

    fn try_push<O: credit::Origin, E: credit::Evidence>(
        loan: &mut credit::Loan<&mut Self, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        event: &mut E,
        input: D,
        rmax: credit::Limits,
        cmax: credit::Limits,
    ) -> stream::Push<D, Self::Error>;
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Error {
    TooLarge { actual: usize, limit: usize },
    LengthMismatch { actual: usize, declared: usize },
    Overflow { current: usize, added: usize },
    InputIncomplete,
    InputFinished,
    SegmentMismatch,
    Credit(credit::Error),
}

const _: () = {
    assert!(core::mem::size_of::<Error>() == 3 * core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Result<(), Error>>() == 3 * core::mem::size_of::<usize>());
};
