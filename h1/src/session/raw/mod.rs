use crate::wire::{self, parsing::Rejection, response::Context};
use core::{borrow::Borrow, convert::Infallible, num::NonZero, pin::Pin};
use dope::core::executor::task::storage::{
    Scope,
    fixed::{Slab, direct},
};
use o3::{
    buffer::{self, storage},
    depot::arena::slab,
    mem::slot,
};
use sark_core::{
    body::{admit, credit, flow},
    decode,
    life::exchange,
    request::{Projection, Values, Wire, frame::proof},
    route::{self, field::query},
};
use sark_http::{
    h1::{codec::canned, framing, head::line},
    payload::fixed,
    request,
};

mod input;
mod receive;
pub use input::{Input, InputRoute, Message, Partial};
use input::{abandon_task, buffer_task};
mod value;
pub use receive::Receive;
use receive::{Decode, append, complete_parts, discard, poll_buffered};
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

mod readhead;
pub use readhead::ReadHead;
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
                .map_err(|_| wire::Failure::PayloadTooLarge)?;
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
        .map_err(|_| Rejection::Close(canned::BAD_REQUEST))?;
    Ok(body)
}

mod seal;
pub use seal::Seal;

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

pub(in crate::session) mod head;
pub use head::{Head, Parsed, RequestScope, Resources, Scanned};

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
