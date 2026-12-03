use o3::{base::Either, buffer::resident::bound};

use crate::{
    field, payload,
    payload::{
        fixed::Body,
        response::{
            self, declared, encoded, headers,
            status::{self, Code},
        },
    },
};

pub mod chunk;

pub enum Sync {}
pub enum Polled<const KNOWN: bool = false> {}
#[derive(Debug)]
pub enum Never {}

pub trait Source<Kind = Polled<true>> {
    const KNOWN: bool = true;

    fn length(&self) -> u64;
}

impl<S> Source<Polled> for S {
    const KNOWN: bool = false;

    fn length(&self) -> u64 {
        0
    }
}

pub trait Transaction<'req, 'd, S, Ranges: Copy + 'd = (), Kind = Sync>: Sized {
    type Done;

    fn fixed<Status: status::Source, H, B>(
        self,
        status: Status::Value,
        fields: H,
        body: B,
    ) -> Self::Done
    where
        H: field::Source<headers::Application>,
        B: response::Body<'d, Ranges>;

    fn statics<'body: 'd, Status: status::Source, H>(
        self,
        status: Status::Value,
        fields: H,
        body: Body<'body>,
    ) -> Self::Done
    where
        H: field::Source<headers::Application>,
    {
        self.fixed::<Status, _, _>(status, fields, body)
    }

    fn sized_static<'body: 'd, Status: status::Source, H, const N: usize>(
        self,
        status: Status::Value,
        fields: H,
        body: &'body [u8; N],
    ) -> Self::Done
    where
        H: field::Source<headers::Application>,
    {
        self.statics::<Status, _>(status, fields, Body::new(body))
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done;

    fn stream<Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        source: Option<S>,
    ) -> Self::Done
    where
        S: Source<Kind>;
}

pub trait Response<'req, 'd, D = (), Ranges: Copy + 'd = ()>: Sized {
    type Kind;
    type Stream;
    type Bound: bound::Bound + 'd;

    const BODY: payload::Kind;
    const DECLARED: Option<declared::Head<Self>> = None;

    fn consume<W: Transaction<'req, 'd, Self::Stream, Ranges, Self::Kind>>(
        self,
        writer: W,
    ) -> W::Done;
}

pub trait Success {
    const STATUS: Code;
    const FIELDS: headers::Group<'static>;
}

impl<S: Success> status::Source for S {
    type Value = ();

    #[inline]
    fn code((): ()) -> Code {
        S::STATUS
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D: Success, B: response::Body<'d, Ranges>>
    Response<'req, 'd, D, Ranges> for B
{
    type Kind = Sync;
    type Stream = Never;
    type Bound = <B as response::Body<'d, Ranges>>::Bound;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: Transaction<'req, 'd, Never, Ranges>>(self, writer: W) -> W::Done {
        writer.fixed::<D, _, _>((), D::FIELDS, self)
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D: Success> Response<'req, 'd, D, Ranges> for () {
    type Kind = Sync;
    type Stream = Never;
    type Bound = bound::AtMost<0>;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: Transaction<'req, 'd, Never, Ranges>>(self, writer: W) -> W::Done {
        writer.statics::<D, _>((), D::FIELDS, Body::new(b""))
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D, L, R> Response<'req, 'd, D, Ranges> for Either<L, R>
where
    L: Response<'req, 'd, D, Ranges, Kind = Sync, Stream = Never>,
    R: Response<'req, 'd, D, Ranges, Kind = Sync, Stream = Never>,
{
    type Kind = Sync;
    type Stream = Never;
    type Bound = bound::Max<L::Bound, R::Bound>;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: Transaction<'req, 'd, Never, Ranges>>(self, writer: W) -> W::Done {
        match self {
            Self::Left(value) => <L as Response<'req, 'd, D, Ranges>>::consume(value, writer),
            Self::Right(value) => <R as Response<'req, 'd, D, Ranges>>::consume(value, writer),
        }
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D, T, E> Response<'req, 'd, D, Ranges> for Result<T, E>
where
    T: Response<'req, 'd, D, Ranges, Kind = Sync, Stream = Never>,
    E: Response<'req, 'd, (), Ranges, Kind = Sync, Stream = Never>,
{
    type Kind = Sync;
    type Stream = Never;
    type Bound = bound::Max<T::Bound, E::Bound>;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: Transaction<'req, 'd, Never, Ranges>>(self, writer: W) -> W::Done {
        match self {
            Ok(value) => <T as Response<'req, 'd, D, Ranges>>::consume(value, writer),
            Err(error) => <E as Response<'req, 'd, (), Ranges>>::consume(error, writer),
        }
    }
}

pub struct Stream<S, H = (), const KNOWN: bool = false> {
    status: Code,
    headers: H,
    stream: Option<S>,
}

impl<S, H, const KNOWN: bool> Stream<S, H, KNOWN> {
    pub fn with_status(mut self, status: Code) -> Self {
        self.status = status;
        self
    }
}

impl<S> Stream<S> {
    pub fn new(stream: Option<S>) -> Self {
        Self {
            status: Code::OK,
            headers: (),
            stream,
        }
    }

    pub fn known(stream: Option<S>) -> Stream<S, (), true>
    where
        S: Source,
    {
        Stream {
            status: Code::OK,
            headers: (),
            stream,
        }
    }
}

impl<S, const KNOWN: bool> Stream<S, (), KNOWN> {
    pub fn headers<H: field::Source<headers::Application>>(
        self,
        headers: H,
    ) -> Stream<S, H, KNOWN> {
        Stream {
            status: self.status,
            headers,
            stream: self.stream,
        }
    }
}

impl<
    'req,
    'd,
    Ranges: Copy + 'd,
    D,
    S: Source<Polled<KNOWN>>,
    H: field::Source<headers::Application>,
    const KNOWN: bool,
> Response<'req, 'd, D, Ranges> for Stream<S, H, KNOWN>
{
    type Kind = Polled<KNOWN>;
    type Stream = S;
    type Bound = bound::Unbounded;

    const BODY: payload::Kind = payload::Kind::Stream;

    fn consume<W: Transaction<'req, 'd, S, Ranges, Self::Kind>>(self, writer: W) -> W::Done {
        writer.stream::<Code>(self.status, self.headers, self.stream)
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D> Response<'req, 'd, D, Ranges> for std::convert::Infallible {
    type Kind = Sync;
    type Stream = Never;
    type Bound = bound::AtMost<0>;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: Transaction<'req, 'd, Never, Ranges>>(self, _: W) -> W::Done {
        match self {}
    }
}
