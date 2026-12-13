use crate::session::output::Activity;
use crate::wire::{
    self,
    body::Payload,
    parsing::{Reason, Rejection},
    response::Context,
};
use core::{borrow::Borrow, convert::Infallible, num::NonZero, ops::ControlFlow, pin::Pin};
use dope_fiber::task::storage::{
    Scope,
    fixed::{Admit, Id, Slab},
};
use o3::{
    base::cell::region,
    buffer::{self, storage},
    depot::arena::slab,
    mem::{Rejected, slot},
};
use sark_core::{
    body::{admit, credit, flow},
    life::exchange,
    manifold::task::{Available, Quota},
    request::{Projection, Read, Values, Wire, frame::proof},
    route::{self, field::query},
};
use sark_http::{
    h1::{
        codec::canned,
        field,
        head::{Admission, Error, line, request::Admitted},
    },
    payload::response::Method,
    request,
};

mod input;
mod receive;
pub use input::{Input, buffers::Buffering, paths::Paths};
use input::{abandon_task, buffer_task};
pub use receive::Receive;
use receive::{append, complete_parts, discard, resume};

pub struct Start<'a, A>(&'a mut A, region::Identity<'a>);

pub struct Installed<'a, 'd> {
    result: Result<(), Reason<'d>>,
    _owner: region::Identity<'a>,
}

impl<'a, A> Start<'a, A> {
    pub fn reject<'d>(self, reason: Reason<'d>) -> Installed<'a, 'd> {
        Installed {
            result: Err(reason),
            _owner: self.1,
        }
    }

    pub fn install<'s, 'd, Flat, Domain, const Q: usize>(
        self,
        (admitted, (), quota): (
            Admit<'_, 's, 'd, Flat, Domain, slab::Heap>,
            (),
            Available<'_, Q>,
        ),
        future: Flat,
    ) -> Installed<'a, 'd>
    where
        A: Activity<Id<'s, 'd, Domain>>,
    {
        let (key, _) = admitted.insert(future);
        quota.charge();
        self.0.park(key);
        Installed {
            result: Ok(()),
            _owner: self.1,
        }
    }
}

pub trait Reserve<'d, 'q, const Q: usize> {
    type Permit;
    type Error: Into<Rejection<'d>>;

    fn reserve(self, quota: [&'q mut u32; Q]) -> Result<Self::Permit, Self::Error>;
}

impl<'d, 'q> Reserve<'d, 'q, 0> for () {
    type Permit = ();
    type Error = Infallible;

    fn reserve(self, _: [&'q mut u32; 0]) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl<'pool, 'brand, 'd, 'q, const Q: usize, const N: usize, Flat, Domain, Case> Reserve<'d, 'q, Q>
    for (
        &'pool mut Scope<'brand, Pin<&mut Slab<'d, Flat, N, Domain, slab::Heap>>>,
        Case,
    )
{
    type Permit = (
        Admit<'pool, 'brand, 'd, Flat, Domain, slab::Heap>,
        Case,
        Available<'q, Q>,
    );
    type Error = Reason<'d>;

    fn reserve(self, quota: [&'q mut u32; Q]) -> Result<Self::Permit, Self::Error> {
        let busy = Reason::capacity(canned::SERVICE_UNAVAILABLE);
        let quota = Quota::available(quota).ok_or(busy)?;
        let admitted = self.0.admit().ok_or(busy)?;
        Ok((admitted, self.1, quota))
    }
}

type Received<'ranges, 'slot, 'd, C, I = admit::Bound<NonZero<usize>>> =
    (usize, Payload<'ranges, 'slot, 'd, C, I>);
type QueryInput<Q, S> =
    <<Q as route::Schema>::Query as query::Fields<Q>>::Input<line::Request<S>, line::Parts>;
type RequestHead<O, R> = Parsed<
    O,
    <R as request::Fields>::RawHeaders,
    <R as route::Schema>::RawParams,
    <<R as route::Schema>::Head as Read<R>>::Layout,
>;
type HeadData<Q, O> = <<Q as route::Schema>::Head as Projection<Q>>::Data<O>;

type Product<K, R, Tail = ()> = slot::Product<Context, exchange::Id<K, u64>, R, Tail>;
type Selected<'s, V, S, T> = slot::Arm<'s, slot::Leaf<V>, T, &'s mut slot::Sum<S, T>>;
type BodyBuffer<'d, C> = <C as flow::Codec<'d>>::Buffer;
type Pages<'d, C> = <BodyBuffer<'d, C> as flow::Buffer<'d>>::Ingress;
type Scan<'d, C> = <BodyBuffer<'d, C> as flow::Buffer<'d>>::Scan;
type Parts<'d, C> = <BodyBuffer<'d, C> as flow::Buffer<'d>>::Parts;
type Credit<'d, C> = <BodyBuffer<'d, C> as flow::Buffer<'d>>::Credit;
type Body<'d, C, P, A, B = usize> = flow::Receiver<'d, C, (), (), P, A, B>;
type Plain<'d, I, H, C, P, B = usize> = slot::Product<(), I, H, Body<'d, C, P, Parts<'d, C>, B>>;
type InputBody<'d, Q, P, B = usize> = Body<
    'd,
    <Q as route::Schema>::Body,
    P,
    <<Q as route::Schema>::Body as flow::Buffer<'d>>::Parts,
    B,
>;

type BufferedIn<'d, Q, K, B, F> = BufferedSlot<'d, Q, Input, K, B, F>;
type TaskInput<'d, R, K, B, F> = BufferedSlot<'d, R, credit::Single, K, B, F>;
type DiscardInput<'s, 'd, R, K, B, F, S, T> = Selected<'s, BufferedSlot<'d, R, (), K, B, F>, S, T>;
type TaskRequest<'d, R, A> = slot::Product<
    (),
    request::Id<'d>,
    <R as route::Own<'d>>::Fields,
    Body<'d, <R as route::Own<'d>>::Codec, admit::Finished, A>,
>;
type Closed<'d, R> = TaskRequest<'d, R, Credit<'d, <R as route::Own<'d>>::Codec>>;
type TaskFinished<'d, R, K> = Product<K, Closed<'d, R>>;
type TaskBuffered<'d, R, K> =
    Product<K, TaskRequest<'d, R, Parts<'d, <R as route::Own<'d>>::Codec>>>;
type BufferedSlot<'d, Q, P, K, B, F> = Product<
    K,
    Open<'d, Q, P, B>,
    (
        Pages<'d, <P as Buffering<'d, Q>>::Codec>,
        (<P as Buffering<'d, Q>>::Account, F),
    ),
>;
type Open<'d, Q, P, B> = slot::Product<
    (),
    <P as Buffering<'d, Q>>::Id,
    <P as Buffering<'d, Q>>::Fields,
    Body<'d, <P as Buffering<'d, Q>>::Codec, admit::Open, <P as Buffering<'d, Q>>::Parts, B>,
>;
type StartResult<'s, 'i, 'd, Q, P, B> = Result<
    (
        slot::Occupied<'s, Open<'d, Q, P, B>, region::Identity<'i>>,
        <P as Buffering<'d, Q>>::Account,
        bool,
    ),
    Rejection<'d>,
>;

mod turn;
pub use turn::Turn;
mod task;
pub(in crate::session) struct Started(());
pub use task::{Task, finish::Finish};

mod seal;
pub use seal::Seal;

pub trait ReadHead<'input, 'cursor, 'fresh, Q, H, Line>:
    Seal<'input, 'cursor, 'fresh> + Sized
where
    Q: route::Schema,
    H: Read<Q>,
{
    fn borrowed(
        &self,
        end: NonZero<u32>,
        layout: H::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<H::Data<&[u8]>, wire::Failure>;

    fn retained(
        &self,
        end: NonZero<u32>,
        layout: H::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<H::Data<storage::Shared>, wire::Failure>;
}

pub trait Origin<Q, H, O>: Borrow<H::Data<O>> + Sized
where
    Q: route::Schema,
    H: Projection<Q>,
    O: request::Source,
{
    type Kept;

    fn release(source: slot::Occupied<'_, Self>) -> Self::Kept;
}

impl<'loan, Q: route::Schema, H: Projection<Q>> Origin<Q, H, &'loan [u8]> for H::Data<&'loan [u8]> {
    type Kept = ();

    fn release(source: slot::Occupied<'_, Self>) {
        drop(source);
    }
}

impl<Q: route::Schema> Origin<Q, Wire, storage::Shared>
    for <Wire as Projection<Q>>::Data<storage::Shared>
{
    type Kept = storage::Shared;

    fn release(source: slot::Occupied<'_, Self>) -> Self::Kept {
        source.into_inner().release()
    }
}

impl<Q, T> Origin<Q, Values<T>, storage::Shared> for T
where
    Q: route::Schema<Frame = proof::Plan, RawParams = ()>,
    T: From<Q::RawHeaders> + Copy,
{
    type Kept = ();

    fn release(source: slot::Occupied<'_, Self>) {
        drop(source);
    }
}

mod head;
use head::Execute;
pub use head::Head;
mod parsed;
pub use parsed::Parsed;
use parsed::reject_decode;

type Scanning<I, S, E> = Result<ControlFlow<I, S>, Rejected<I, E>>;

pub struct Scanned<Q: route::Schema, A, S: Read<Q>, O> {
    pub parsed: Parsed<O, Q::RawHeaders, Q::RawParams, S::Layout>,
    pub permit: A,
    pub head: Admitted<()>,
}

impl<'i, 'c, 'f, Q: route::Schema, A: Admission, S: Read<Q>>
    Scanned<Q, A, S, line::Request<&'i mut crate::Cursor<'c, 'f>>>
{
    pub fn scan<const NEGOTIATE: bool>(
        origin: line::Request<&'i mut crate::Cursor<'c, 'f>>,
        params: Q::RawParams,
        mut fields: Query<Q::RawHeaders>,
        method: Method,
    ) -> Scanning<&'i mut crate::Cursor<'c, 'f>, Self, Error<Q::Error, A::Error>> {
        let mut permit = A::default();
        let (end, head) = match field::Cursor::request::<Q, A, S::Layout, NEGOTIATE>(
            &origin.request(),
            128,
            method,
            &mut fields.raw,
            &mut permit,
        ) {
            Ok(Some(scan)) => scan,
            Ok(None) => return Ok(ControlFlow::Break(origin.into_source())),
            Err(error) => return Err(Rejected::new(origin.into_source(), error)),
        };
        Ok(ControlFlow::Continue(Self {
            parsed: Parsed {
                origin,
                end,
                layout: head.layout,
                params,
                fields,
            },
            permit,
            head: Admitted {
                layout: (),
                framing: head.framing,
                connection: head.connection,
                coding: head.coding,
            },
        }))
    }
}

pub struct Query<H> {
    pub(crate) raw: H,
    parsed: Option<bool>,
}

impl<H: Default> Default for Query<H> {
    fn default() -> Self {
        Self {
            raw: H::default(),
            parsed: None,
        }
    }
}

impl<H: Default> Query<H> {
    pub fn ready(fields: Option<H>) -> Self {
        match fields {
            Some(raw) => Self {
                raw,
                parsed: Some(true),
            },
            None => Self {
                raw: H::default(),
                parsed: Some(false),
            },
        }
    }

    fn admit<'d, R: route::Schema<RawHeaders = H>, S: buffer::raw::Source>(
        &mut self,
        input: &QueryInput<R, S>,
    ) -> Result<(), Reason<'d>> {
        match self.parsed {
            Some(true) => Ok(()),
            Some(false) => Err(Reason::protocol(canned::BAD_REQUEST)),
            None => <R::Query as query::Fields<R>>::parse_input::<S>(&mut self.raw, input)
                .map_err(|_cause| Reason::protocol(canned::BAD_REQUEST)),
        }
    }

    fn admit_line<'d, R: route::Schema<RawHeaders = H>, S: buffer::raw::Source>(
        &mut self,
        input: &line::Request<S>,
    ) -> Result<(), Reason<'d>> {
        match self.parsed {
            Some(true) => Ok(()),
            Some(false) => Err(Reason::protocol(canned::BAD_REQUEST)),
            None => <R::Query as query::Fields<R>>::parse_line(&mut self.raw, input)
                .map_err(|_cause| Reason::protocol(canned::BAD_REQUEST)),
        }
    }
}

mod eager;
pub use eager::Eager;

pub struct RequestScope<'a, T, L> {
    pub(super) turn: &'a mut T,
    pub(super) life: &'a mut L,
}

impl<'a, T, L> RequestScope<'a, T, L> {
    pub fn new(turn: &'a mut T, life: &'a mut L) -> Self {
        Self { turn, life }
    }
}

pub struct Resources<'env, 'quota, S, G, P, const Q: usize> {
    pub app: &'env S,
    pub gzip: G,
    pub stream: P,
    pub quota: [&'quota mut u32; Q],
}

struct Consumption<'a, 'c, 'f> {
    input: super::Checked<'a, 'c, 'f>,
    discard: usize,
}

#[derive(Clone, Copy)]
pub struct Message<K, I> {
    pub response: Context,
    pub exchange: exchange::Id<K, u64>,
    pub id: I,
}

pub struct Partial<'slot, 'd, C: flow::Codec<'d>, B: admit::Extent> {
    pages: &'slot mut Pages<'d, C>,
    scan: Scan<'d, C>,
    track: admit::Track<admit::Open, B>,
}
