use std::{convert::Infallible, fmt::NumBuffer, marker::PhantomData};

use o3::{base::Either, buffer::resident::bound};

use crate::http::{
    field::{self, date, head::Length},
    payload,
    payload::{
        fixed::Body,
        response::{
            self, Content, Method, declared, encoded, headers,
            status::{self, Code},
        },
    },
};

pub mod chunk;
mod counter;
pub mod route;
pub(in crate::http) use counter::Counter;

pub enum Sync {}
pub enum Polled<const KNOWN: bool = false> {}
#[derive(Debug)]
pub enum Never {}

#[doc(hidden)]
pub trait Extent<K>: Counter<K> {
    type Count: Copy + Default;
    fn remaining(_: &mut Self::Count) -> Option<&mut u64> {
        None
    }
}
impl<S> Extent<Sync> for S {
    type Count = ();
}
impl<S> Extent<Polled> for S {
    type Count = ();
}
impl<S> Extent<Polled<true>> for S {
    type Count = u64;

    fn remaining(count: &mut u64) -> Option<&mut u64> {
        Some(count)
    }
}

pub trait Source<Kind = Polled<true>>: Extent<Kind> {
    fn length(&self) -> u64;
}

impl<S> Source<Polled> for S {
    fn length(&self) -> u64 {
        0
    }
}

pub trait Transaction<'req, 'd, S, Ranges: Copy + 'd = (), Kind = Sync>: Sized {
    type Done;

    const RESIDENT: bool = false;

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

    fn resident<Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: chunk::Chunk<'d>,
    ) -> Self::Done
    where
        S: From<chunk::Chunk<'d>> + Source<Kind>,
    {
        self.stream::<Status>(status, fields, Some(S::from(body)))
    }
}

pub trait Stage<'d, S>: Sized {
    type Stamp: date::Value;
    type Entry;
    type Grant;
    type Target;
    type Storage;
    type Done;
    const METHOD: u8;

    fn stamp(&self) -> Option<Self::Stamp>;
    fn split(self) -> (Self::Entry, Self::Target, Self::Storage);
    fn admit(
        entry: Self::Entry,
        status: Code,
        method: Option<Method>,
    ) -> Result<(Self::Grant, Method), Self::Done>;
    fn prepare<V: response::Body<'d, Infallible>>(
        grant: Self::Grant,
        target: Self::Target,
        storage: Self::Storage,
        fields: impl field::Source,
        body: V,
        source: Option<S>,
    ) -> Self::Done;
    fn encode<const EXACT: bool>(
        grant: Self::Grant,
        target: Self::Target,
        storage: Self::Storage,
        fields: impl field::Source,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done;
    fn resident(
        grant: Self::Grant,
        target: Self::Target,
        storage: Self::Storage,
        fields: impl field::Source,
        body: chunk::Chunk<'d>,
        bytes: usize,
    ) -> Self::Done
    where
        S: From<chunk::Chunk<'d>>;
}

fn begin<'d, S, T: Stage<'d, S>>(
    entry: T::Entry,
    status: Code,
) -> Result<(T::Grant, Content), T::Done> {
    let method = match T::METHOD {
        code if code == Method::Other as u8 => Some(Method::Other),
        code if code == Method::Head as u8 => Some(Method::Head),
        code if code == Method::Connect as u8 => Some(Method::Connect),
        _ => None,
    };
    let (grant, method) = T::admit(entry, status, method)?;
    Ok((grant, Content::new(method, status.as_u16())))
}

impl<'d, S, Kind, T: Stage<'d, S>> Transaction<'_, 'd, S, Infallible, Kind> for T {
    type Done = T::Done;
    const RESIDENT: bool = true;

    fn fixed<
        Status: status::Source,
        H: field::Source<headers::Application>,
        V: response::Body<'d, Infallible>,
    >(
        self,
        status: Status::Value,
        fields: H,
        body: V,
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields, self.stamp());
        let (entry, target, storage) = self.split();
        let (grant, content) = match begin::<S, T>(entry, status) {
            Ok(pair) => pair,
            Err(done) => return done,
        };
        if content.allows_data() {
            T::prepare(grant, target, storage, fields, body, None)
        } else {
            T::prepare(grant, target, storage, fields, Body::new(&[]), None)
        }
    }

    fn sized_static<
        'body: 'd,
        Status: status::Source,
        H: field::Source<headers::Application>,
        const N: usize,
    >(
        self,
        status: Status::Value,
        fields: H,
        body: &'body [u8; N],
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields, self.stamp());
        let (entry, target, storage) = self.split();
        let (grant, content) = match begin::<S, T>(entry, status) {
            Ok(pair) => pair,
            Err(done) => return done,
        };
        let (length, body) = content.sized_static(status, body);
        T::prepare(grant, target, storage, (fields, length), body, None)
    }

    fn encoded<const EXACT: bool, Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: impl encoded::Source<EXACT>,
    ) -> Self::Done {
        let (status, fields) = Status::fields(status, fields, self.stamp());
        let (entry, target, storage) = self.split();
        let (grant, content) = match begin::<S, T>(entry, status) {
            Ok(pair) => pair,
            Err(done) => return done,
        };
        if content.allows_data() {
            T::encode::<EXACT>(grant, target, storage, fields, body)
        } else {
            T::prepare(grant, target, storage, fields, Body::new(&[]), None)
        }
    }

    fn stream<Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        source: Option<S>,
    ) -> Self::Done
    where
        S: Source<Kind>,
    {
        let (status, fields) = Status::fields(status, fields, self.stamp());
        let (entry, target, storage) = self.split();
        let (grant, content) = match begin::<S, T>(entry, status) {
            Ok(pair) => pair,
            Err(done) => return done,
        };
        let mut digits = NumBuffer::new();
        let length = Length::new(
            content.length::<S, Kind>(status, source.as_ref()),
            &mut digits,
        );
        let source = if content.allows_data() { source } else { None };
        T::prepare(
            grant,
            target,
            storage,
            (fields, length),
            Body::new(&[]),
            source,
        )
    }

    fn resident<Status: status::Source>(
        self,
        status: Status::Value,
        fields: impl field::Source<headers::Application>,
        body: chunk::Chunk<'d>,
    ) -> Self::Done
    where
        S: From<chunk::Chunk<'d>> + Source<Kind>,
    {
        let (status, fields) = Status::fields(status, fields, self.stamp());
        let (entry, target, storage) = self.split();
        let (grant, content) = match begin::<S, T>(entry, status) {
            Ok(pair) => pair,
            Err(done) => return done,
        };
        let bytes = body.owner().len();
        let known = content.is_counted::<S, Kind>(status);
        let mut digits = NumBuffer::new();
        let length = Length::new(known.then_some(bytes as u64), &mut digits);
        let fields = (fields, length);
        if content.allows_data() {
            <T as Stage<'d, S>>::resident(grant, target, storage, fields, body, bytes)
        } else {
            T::prepare(grant, target, storage, fields, Body::new(&[]), None)
        }
    }
}

pub trait Emit<'req, 'd, D = (), Ranges: Copy + 'd = ()>: Sized {
    type Kind;
    type Stream: Extent<Self::Kind>;
    type Bound: bound::Bound + 'd;

    const BODY: payload::Kind;
    const MAX_LEN: usize = usize::MAX;
    const DECLARED: Option<declared::Head<'d, Self>> = None;

    fn consume<W: Transaction<'req, 'd, Self::Stream, Ranges, Self::Kind>>(
        self,
        writer: W,
    ) -> W::Done;
}

pub trait Success: headers::Fields {
    const STATUS: Code;
}

impl<'req, 'd, Ranges: Copy + 'd, D: Success, B: response::Body<'d, Ranges>>
    Emit<'req, 'd, D, Ranges> for B
{
    type Kind = Sync;
    type Stream = Never;
    type Bound = <B as response::Body<'d, Ranges>>::Bound;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: Transaction<'req, 'd, Never, Ranges>>(self, writer: W) -> W::Done {
        writer.fixed::<D, _, _>((), PhantomData::<D>, self)
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D: Success> Emit<'req, 'd, D, Ranges> for () {
    type Kind = Sync;
    type Stream = Never;
    type Bound = bound::AtMost<0>;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: Transaction<'req, 'd, Never, Ranges>>(self, writer: W) -> W::Done {
        writer.statics::<D, _>((), PhantomData::<D>, Body::new(b""))
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D, L, R> Emit<'req, 'd, D, Ranges> for Either<L, R>
where
    L: Emit<'req, 'd, D, Ranges, Kind = Sync, Stream = Never>,
    R: Emit<'req, 'd, D, Ranges, Kind = Sync, Stream = Never>,
{
    type Kind = Sync;
    type Stream = Never;
    type Bound = bound::Max<L::Bound, R::Bound>;

    const BODY: payload::Kind = payload::Kind::Inline;
    const MAX_LEN: usize = if L::MAX_LEN > R::MAX_LEN {
        L::MAX_LEN
    } else {
        R::MAX_LEN
    };

    fn consume<W: Transaction<'req, 'd, Never, Ranges>>(self, writer: W) -> W::Done {
        match self {
            Self::Left(value) => <L as Emit<'req, 'd, D, Ranges>>::consume(value, writer),
            Self::Right(value) => <R as Emit<'req, 'd, D, Ranges>>::consume(value, writer),
        }
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D, T, E> Emit<'req, 'd, D, Ranges> for Result<T, E>
where
    T: Emit<'req, 'd, D, Ranges, Kind = Sync, Stream = Never>,
    E: Emit<'req, 'd, (), Ranges, Kind = Sync, Stream = Never>,
{
    type Kind = Sync;
    type Stream = Never;
    type Bound = bound::Max<T::Bound, E::Bound>;

    const BODY: payload::Kind = payload::Kind::Inline;
    const MAX_LEN: usize = if T::MAX_LEN > E::MAX_LEN {
        T::MAX_LEN
    } else {
        E::MAX_LEN
    };

    fn consume<W: Transaction<'req, 'd, Never, Ranges>>(self, writer: W) -> W::Done {
        match self {
            Ok(value) => <T as Emit<'req, 'd, D, Ranges>>::consume(value, writer),
            Err(error) => <E as Emit<'req, 'd, (), Ranges>>::consume(error, writer),
        }
    }
}

pub struct Stream<S, H = (), const KNOWN: bool = false, C = ()> {
    status: C,
    headers: H,
    stream: Option<S>,
}

impl<S, H, const KNOWN: bool, C> Stream<S, H, KNOWN, C> {
    pub fn with_status(self, status: Code) -> Stream<S, H, KNOWN, Code> {
        Stream {
            status,
            headers: self.headers,
            stream: self.stream,
        }
    }
}

impl<S: Source<Polled<KNOWN>>, const KNOWN: bool> Stream<S, (), KNOWN> {
    pub fn new(stream: Option<S>) -> Self {
        Self {
            status: (),
            headers: (),
            stream,
        }
    }
}

impl<S, const KNOWN: bool, C> Stream<S, (), KNOWN, C> {
    pub fn headers<H: field::Source<headers::Application>>(
        self,
        headers: H,
    ) -> Stream<S, H, KNOWN, C> {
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
    C: status::Source<Value = C>,
> Emit<'req, 'd, D, Ranges> for Stream<S, H, KNOWN, C>
{
    type Kind = Polled<KNOWN>;
    type Stream = S;
    type Bound = bound::Unbounded;

    const BODY: payload::Kind = payload::Kind::Stream;

    fn consume<W: Transaction<'req, 'd, S, Ranges, Self::Kind>>(self, writer: W) -> W::Done {
        writer.stream::<C>(self.status, self.headers, self.stream)
    }
}

impl<'req, 'd, Ranges: Copy + 'd, D> Emit<'req, 'd, D, Ranges> for Infallible {
    type Kind = Sync;
    type Stream = Never;
    type Bound = bound::AtMost<0>;

    const BODY: payload::Kind = payload::Kind::Inline;

    fn consume<W: Transaction<'req, 'd, Never, Ranges>>(self, _: W) -> W::Done {
        match self {}
    }
}
