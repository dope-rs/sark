use crate::wire::{self, body::Payload, parsing::Rejection, response::Context};
use core::{borrow::Borrow, convert::Infallible, fmt::Debug, num::NonZero, pin::Pin};
use dope::core::executor::task::storage::{
    Scope,
    fixed::{Slab, direct},
};
use o3::{
    buffer::{self, storage},
    depot::arena::slab,
    mem::{Rejected, slot},
};
use sark_core::{
    body::{admit, credit, flow},
    decode,
    life::{self, exchange, sequence},
    request::{Projection, Values, Wire, frame::proof},
    route::{self, field::query},
};
use sark_http::{
    h1::{
        chunk,
        codec::canned,
        field, framing,
        head::{line, request::Fields},
    },
    payload::fixed,
    request,
};

mod input;
mod receive;
pub use input::Input;
use input::{abandon_task, buffer_task};
mod value;
pub use receive::Receive;
use receive::{Decode, append, complete_parts, discard, poll_buffered, resume};
pub use value::Value;

// SAFETY: shared access cannot advance either cursor. The borrowed slice and
// exclusive Snapshot keep their exact visible bytes until the loan is consumed.
unsafe impl buffer::raw::Source for &mut crate::Cursor<'_, '_> {}

pub trait Reserve<'d, const Q: usize> {
    type Permit;
    type Error: Into<Rejection<'d>>;

    fn reserve(self, quota: &[&mut u32; Q]) -> Result<Self::Permit, Self::Error>;
}

impl<'d> Reserve<'d, 0> for () {
    type Permit = ();
    type Error = Infallible;

    fn reserve(self, _: &[&mut u32; 0]) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl<'pool, 'brand, 'd, const Q: usize, const N: usize, Flat, Domain, Case> Reserve<'d, Q>
    for (
        &'pool mut Scope<'brand, Pin<&mut Slab<'d, Flat, N, Domain, slab::Heap>>>,
        Case,
    )
{
    type Permit = (
        direct::raw::Admit<'pool, 'brand, 'd, Flat, Domain, slab::Heap>,
        Case,
    );
    type Error = fixed::Body<'d>;

    fn reserve(self, quota: &[&mut u32; Q]) -> Result<Self::Permit, Self::Error> {
        const {
            assert!(Q <= 1);
        }
        for credit in quota {
            if **credit == 0 {
                return Err(canned::SERVICE_UNAVAILABLE);
            }
        }
        let admitted = self.0.admit().ok_or(canned::SERVICE_UNAVAILABLE)?;
        Ok((admitted, self.1))
    }
}

type Received<'ranges, 'slot, 'd, C> = (usize, Payload<'ranges, 'slot, 'd, C>);
type QueryInput<Q, S> =
    <<Q as route::Schema>::Query as query::Fields<Q>>::Input<line::Request<S>, line::Parts>;
type HeadData<Q, O> = <<Q as route::Schema>::Head as Projection<Q>>::Data<O>;

type Product<Tag, K, A, H, R, I, G, F> =
    Input<Tag, Context, exchange::Id<K, u64>, A, decode::raw::Buffered<(), H, R, I>, G, F>;
type BodyBuffer<'d, C> = <C as flow::raw::Codec<'d>>::Buffer;
type Pages<'d, C> = <BodyBuffer<'d, C> as flow::raw::Buffer<'d>>::Ingress;
type Scan<'d, C> = <BodyBuffer<'d, C> as flow::raw::Buffer<'d>>::Scan;
type Parts<'d, C> = <BodyBuffer<'d, C> as flow::raw::Buffer<'d>>::Parts;
type Credit<'d, C> = <BodyBuffer<'d, C> as flow::raw::Buffer<'d>>::Credit;
type Body<'d, C, P, A, B = usize> = flow::raw::Receiver<'d, C, (), (), P, A, B>;
type InputBody<'d, Q, P, B = usize> = Body<
    'd,
    <Q as route::Schema>::Body,
    P,
    <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Parts,
    B,
>;

type BufferedInput<'d, Tag, Q, K, B, Frame> = Product<
    Tag,
    K,
    (),
    HeadData<Q, storage::Shared>,
    InputBody<'d, Q, admit::Open, B>,
    (),
    Pages<'d, <Q as route::Schema>::Body>,
    Frame,
>;
type TaskInput<'d, Tag, R, K, B, F> = Product<
    Tag,
    K,
    credit::raw::Account,
    <R as route::Own<'d>>::Fields,
    Body<
        'd,
        <R as route::Own<'d>>::Codec,
        admit::Open,
        Credit<'d, <R as route::Own<'d>>::Codec>,
        B,
    >,
    request::Id<'d>,
    Pages<'d, <R as route::Own<'d>>::Codec>,
    F,
>;
type DiscardedTaskInput<'d, Tag, R, K, B, F> = Product<
    Tag,
    K,
    (),
    <R as route::Own<'d>>::Fields,
    Body<'d, (), admit::Open, (), B>,
    request::Id<'d>,
    (),
    F,
>;
type TaskRequest<'d, R, A> = decode::raw::Buffered<
    (),
    <R as route::Own<'d>>::Fields,
    Body<'d, <R as route::Own<'d>>::Codec, admit::Finished, A>,
    request::Id<'d>,
>;
type TaskFinished<'d, Tag, R, K> = Input<
    Tag,
    Context,
    exchange::Id<K, u64>,
    credit::raw::Account,
    TaskRequest<'d, R, Credit<'d, <R as route::Own<'d>>::Codec>>,
    (),
    (),
>;
type TaskBuffered<'d, Tag, R, K> = Input<
    Tag,
    Context,
    exchange::Id<K, u64>,
    (),
    TaskRequest<'d, R, Parts<'d, <R as route::Own<'d>>::Codec>>,
    (),
    (),
>;
type DiscardedTaskFinished<'d, Tag, R, K> = Product<
    Tag,
    K,
    (),
    <R as route::Own<'d>>::Fields,
    Body<'d, (), admit::Finished, ()>,
    request::Id<'d>,
    (),
    (),
>;

type BufferedSlot<'d, Q, P, Tag, K, B, F> = Product<
    Tag,
    K,
    <P as Buffering<'d, Q>>::Account,
    <P as Buffering<'d, Q>>::Fields,
    Body<'d, <P as Buffering<'d, Q>>::Codec, admit::Open, <P as Buffering<'d, Q>>::Parts, B>,
    <P as Buffering<'d, Q>>::Id,
    Pages<'d, <P as Buffering<'d, Q>>::Codec>,
    F,
>;

/// # Safety
/// The selected layout owns exactly the fields initialized and released by this operation.
pub unsafe trait Buffering<'d, Q: route::Schema>: Sized {
    type Codec: flow::raw::Codec<'d>;
    type Fields;
    type Id: Copy;
    type Account;
    type Parts: Default;
    type Work<Tag: Copy>: Copy;

    /// # Safety
    /// The selected slot and initialized pages belong to this admitted route and phase.
    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        partial: Partial<'root, 'd, Self::Codec, B, Frame, Tag, Self::Work<Tag>>,
        head: HeadData<Q, storage::Shared>,
        message: Message<K, Self::Id>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence;
}

mod turn;
pub use turn::Turn;
mod task;
pub use task::Task;

fn admit_head<'d, const EMPTY: bool, Q: route::Schema, S: buffer::raw::Source>(
    framing: framing::RequestBody,
    maximum: usize,
    fields: &mut Q::RawHeaders,
    head: &impl Borrow<QueryInput<Q, S>>,
    proof: &mut impl credit::Evidence,
) -> Result<framing::RequestBody<admit::Bound<NonZero<usize>>>, Rejection<'d>> {
    use framing::RequestBody;

    let body = match framing {
        RequestBody::Fixed(declared) => {
            let bound = admit::Bound::try_fixed(declared, maximum)
                .map_err(|_bound| wire::Failure::PayloadTooLarge)?;
            if EMPTY {
                return Err(wire::Failure::BadRequest.into());
            }
            RequestBody::Fixed(bound)
        }
        RequestBody::Chunked if EMPTY => return Err(wire::Failure::BadRequest.into()),
        RequestBody::Chunked => RequestBody::Chunked,
        RequestBody::Empty => RequestBody::Empty,
    };
    credit::Mutation::Head.record(proof);
    <Q::Query as query::Fields<Q>>::parse_input::<S>(fields, head.borrow())
        .map_err(|_query| Rejection::Close(canned::BAD_REQUEST))?;
    Ok(body)
}

mod seal;
pub use seal::Seal;

pub trait ReadHead<'input, 'cursor, 'fresh, const FRESH: bool, Q, H, Line>:
    Seal<'input, 'cursor, 'fresh, FRESH> + Sized
where
    Q: route::Schema,
    H: Projection<Q>,
{
    type Complete<'loan>: Origin<Q, H, Self::Backing<'loan>>;
    type Rejected;

    /// # Safety
    /// Layout and fields describe this unchanged admitted head prefix.
    unsafe fn borrowed(
        &self,
        end: NonZero<u32>,
        layout: request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<H::Data<&[u8]>, wire::Failure>;

    /// # Safety
    /// Layout and fields describe this unchanged admitted head prefix.
    unsafe fn retained(
        &self,
        end: NonZero<u32>,
        layout: request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<H::Data<storage::Shared>, wire::Failure>;

    /// # Safety
    /// The fields and layout describe this completed, unchanged head prefix.
    unsafe fn complete<'loan>(
        source: Self::Source,
        input: crate::View<'loan>,
        end: NonZero<u32>,
        layout: request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<Self::Complete<'loan>, Rejected<Self::Rejected, wire::Failure>>;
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

impl<'loan, Q: route::Schema> Origin<Q, Wire, &'loan [u8]>
    for <Wire as Projection<Q>>::Data<&'loan [u8]>
{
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
        source.into_inner().into_owner().into_owner()
    }
}

impl<Q, T, S, O> Origin<Q, Values<T>, O> for Values<T, S>
where
    Q: route::Schema<Frame = proof::Maybe, RawParams = ()>,
    T: From<Q::RawHeaders> + Copy,
    O: request::Source,
{
    type Kept = S;

    fn release(source: slot::Occupied<'_, Self>) -> S {
        source.into_inner().owner
    }
}

impl<Q, T> Origin<Q, Values<T>, storage::Shared> for T
where
    Q: route::Schema<Frame = proof::Maybe, RawParams = ()>,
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

fn reject_decode<const HEAD: bool, const POLLED: bool, C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
    backing: impl Sized,
    error: &impl Debug,
    reason: &mut Option<fixed::Body<'_>>,
) {
    if POLLED {
        drop(backing);
    }
    if HEAD {
        life.reject(exchange);
    } else {
        exchange.retire(life, life::Outcome::Rejected);
    }
    life.diagnostic(error);
    *reason = Some(wire::Failure::Route(route::Reject::Unavailable).body());
}

pub struct Scanned<H, P, A> {
    pub end: field::End,
    pub fields: H,
    pub params: P,
    pub permit: A,
    pub canonical: Fields,
}

pub struct RequestScope<'a, R, T, L> {
    pub(super) state: *mut R,
    pub(super) turn: *mut T,
    pub(super) life: &'a mut L,
}

impl<'a, R, T, L> RequestScope<'a, R, T, L> {
    pub fn new(state: *mut R, turn: &'a mut T, life: &'a mut L) -> Self {
        Self { state, turn, life }
    }
}

pub struct Resources<'env, 'quota, S, D, G, P, const Q: usize> {
    pub app: &'env S,
    pub date: D,
    pub gzip: G,
    pub stream: P,
    pub quota: [&'quota mut u32; Q],
}

pub struct Consumption<'cursor, 'fresh, W> {
    pub(super) input: *mut crate::Cursor<'cursor, 'fresh>,
    pub(super) wire: W,
    pub(super) consumed: usize,
    pub(super) discard: usize,
}

#[derive(Clone, Copy)]
pub struct Message<K, I> {
    pub response: Context,
    pub exchange: exchange::Id<K, u64>,
    pub id: I,
}

pub struct InputRoute<'limit, T, W> {
    limits: &'limit chunk::Limit,
    empty: T,
    fixed: (T, W),
    chunked: (T, W),
}

pub struct Partial<'slot, 'd, C: flow::raw::Codec<'d>, B: admit::Extent, Frame, T, W> {
    pages: slot::Occupied<'slot, Pages<'d, C>>,
    scan: Scan<'d, C>,
    track: admit::Track<admit::Open, B>,
    frame: Frame,
    empty: T,
    phase: (T, W),
}

/// # Safety
/// Move source into the matching phase at place, keeping id/context unchanged.
/// Return that slot's sole destruction right, without pinning or other retained borrows.
pub unsafe trait Install<'d, Flat> {
    type Reply;

    fn defer<'slot>(
        self,
        place: slot::raw::Vacant<'slot, Flat>,
        reply: slot::Occupied<'_, Self::Reply>,
        id: request::Id<'d>,
        response: Context,
    ) -> slot::Occupied<'slot, Flat>;
}
