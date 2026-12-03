use crate::{
    pump,
    route::PolicyOf,
    server::{date, deadline, payload},
    session::{self, Completion, Empty, Flow, Full, Request, extend, fragment, publish, reject},
    switch,
    wire::{
        self, InputError,
        body::{Complete, Payload},
        head::{Cold, Connection, Header},
        output::{self, Headers, Written},
        parsing::Rejection,
        recv,
        response::{self, Context},
    },
};
use core::{
    borrow::Borrow,
    convert::Infallible,
    fmt::Debug,
    mem::{ManuallyDrop, MaybeUninit, align_of, forget, size_of, take},
    num::NonZero,
    ops::ControlFlow,
    pin::Pin,
    ptr::{self, NonNull},
    slice, str,
    task::Poll,
};
use dope::core::executor::task::storage::{
    Scope,
    fixed::{Id, Slab, direct},
};
use dope::core::executor::task::{Fiber, Stream, context};
use dope::{
    core::driver::{self, route::Identity},
    manifold::network::{
        conn::egress::{self, exec, reserve},
        listener::conn::{
            self,
            write::{
                self, HEADER_CAPACITY,
                body::{Error, Failure},
                error,
            },
        },
        wire::Spec,
    },
    net::link::egress::data,
};
use o3::{
    buffer::{
        self, hold,
        resident::{self, bound::Bound},
        segments, storage,
        write::Sink,
    },
    depot::arena::slab,
    mem::{self, Rejected, slot},
};
use sark_core::{
    body::{self, admit, credit, flow, ingress},
    decode::incoming,
    duplex::{self, machine},
    life::{
        self,
        audit::Snapshot,
        exchange,
        response::{Capture, Record},
        sequence,
    },
    manifold::{Content, task::response::StreamSlot},
    request::{BindError, Projection, Read, Values, Wire, frame::proof},
    route::{self, Reject, field::query, guard},
};
use sark_http::{
    field::head::Flags,
    h1::{
        chunk,
        codec::canned,
        field, framing,
        head::{
            self, line,
            request::Fields,
            response::{Date, Server},
        },
        target,
    },
    method,
    payload::{
        fixed,
        response::{
            Method,
            dispatch::{self, chunk::Chunk},
        },
    },
    preface::Prefix,
    request::{self, span::Span},
};
use sark_ws::server;

pub trait Activity<K = Infallible>: Default {
    type Key;

    fn key(&self) -> Option<&Self::Key>;
    fn park(&mut self, key: K);

    fn is_active(&self) -> bool {
        self.key().is_some()
    }

    fn cancel<'d, const STAGED: bool, const Q: usize, ID, Flat, L>(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, ID>,
        quota: [&mut u32; Q],
        life: &mut L,
        exchange: Option<exchange::Id<conn::Id<'d, ID>, u64>>,
    ) where
        ID: Identity,
        L: sequence::Mode<conn::Id<'d, ID>>,
    {
        const {
            assert!(Q <= 1);
        }
        member.discard();
        *self = Self::default();
        for credit in quota {
            *credit += 1;
        }
        if let Some(exchange) = exchange {
            if STAGED {
                task_ready::<_, _, false, 0>(life, exchange);
            } else {
                life.observe(life::Event::TaskCancelled(exchange));
            }
            exchange.retire(life, life::Outcome::Cancelled);
        }
    }
}

impl Activity for () {
    type Key = Infallible;

    fn key(&self) -> Option<&Self::Key> {
        None
    }

    fn park(&mut self, never: Infallible) {
        match never {}
    }
}

impl<I> Activity for Option<I> {
    type Key = I;

    fn key(&self) -> Option<&I> {
        self.as_ref()
    }

    fn park(&mut self, never: Infallible) {
        match never {}
    }
}

impl<'s, 'd, D> Activity<Id<'s, 'd, D>> for Option<Id<'s, 'd, D>> {
    type Key = Id<'s, 'd, D>;

    fn key(&self) -> Option<&Self::Key> {
        self.as_ref()
    }

    fn park(&mut self, key: Self::Key) {
        *self = Some(key);
    }
}

#[repr(C)]
struct Pending<I, P> {
    tag: u8,
    key: I,
    value: MaybeUninit<P>,
}

#[derive(Default)]
#[repr(u8)]
pub enum Active<I, P> {
    #[default]
    Idle = 0,
    Task {
        key: I,
    },
    Pending {
        key: I,
        value: P,
    },
}

impl<I, P> self::Activity for Active<I, P> {
    type Key = I;

    fn key(&self) -> Option<&I> {
        match self {
            Self::Idle => None,
            Self::Task { key } | Self::Pending { key, .. } => Some(key),
        }
    }

    fn park(&mut self, never: Infallible) {
        match never {}
    }
}

impl<'s, 'd, D, P> self::Activity<Id<'s, 'd, D>> for Active<Id<'s, 'd, D>, P> {
    type Key = Id<'s, 'd, D>;

    fn key(&self) -> Option<&Self::Key> {
        <Self as self::Activity>::key(self)
    }

    fn park(&mut self, key: Self::Key) {
        *self = Self::Task { key };
    }
}

impl<I, P> Active<I, P> {
    /// # Safety
    /// Active must be Task or Pending. Restore its tag and field ownership before
    /// accessing the whole Active again.
    unsafe fn pending(&mut self) -> (&mut u8, &mut MaybeUninit<P>) {
        // SAFETY: repr(u8) fixes the tag and C-layout fields of both occupied variants.
        let value = unsafe { &mut *ptr::from_mut(self).cast::<Pending<I, P>>() };
        (&mut value.tag, &mut value.value)
    }
}

#[repr(C)]
pub struct Value<T, V> {
    pub tag: T,
    pub value: V,
}

#[repr(C)]
pub struct Input<T, P, E, A, Request, G, F> {
    pub tag: T,
    pub response: P,
    pub exchange: E,
    pub account: A,
    pub request: Request,
    pub ingress: G,
    pub frame: F,
}

type StreamPool<'brand, 'store, 'd, Flat, Domain, const N: usize> =
    Scope<'brand, Pin<&'store mut Slab<'d, Flat, N, Domain, slab::Heap>>>;

// SAFETY: shared access cannot advance either cursor. The borrowed slice and
// exclusive Snapshot keep their exact visible bytes until the loan is consumed.
unsafe impl buffer::raw::Source for &mut crate::Cursor<'_, '_> {}

impl<'d, Tag: Copy, H, C, P, B, G, F, K: Copy>
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        (),
        incoming::raw::Buffered<
            (),
            H,
            flow::raw::Receiver<'d, C, (), (), P, <C as flow::raw::Buffer<'d>>::Parts, B>,
            (),
        >,
        G,
        F,
    >
where
    C: flow::raw::Buffer<'d>,
    P: admit::Phase<Storage<'d, C, (), ()> = <C as flow::raw::Buffer<'d>>::Storage<(), ()>>,
    B: admit::Extent,
{
    /// # Safety
    /// The original root is this selected product and may next be read only as Empty.
    pub unsafe fn cancel<L>(input: slot::Occupied<'_, Self>, empty: Tag, life: &mut L)
    where
        L: sequence::Mode<K>,
    {
        use body::{Intake, credit::Disposition};
        use flow::raw::Receiver;
        let exchange = input.exchange;
        let mut input = ManuallyDrop::new(input.into_uninit());
        let selected = input.get_mut().as_mut_ptr();
        unsafe {
            ptr::addr_of_mut!((*selected).tag).write(empty);
        }
        {
            let mut event = life.body(exchange);
            let body: slot::Occupied<
                '_,
                Receiver<'d, C, (), (), P, <C as flow::raw::Buffer<'d>>::Parts, B>,
            > = unsafe {
                slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.body).cast())
                    .assume_init()
            };
            if <C as flow::raw::Buffer<'d>>::INTAKE == Intake::Scan {
                unsafe {
                    ptr::drop_in_place(ptr::addr_of_mut!((*selected).request.head));
                }
                drop(body);
            } else {
                let amount = body.retained();
                drop(body);
                amount.released(&mut event, Disposition::Discarded);
                unsafe {
                    ptr::drop_in_place(ptr::addr_of_mut!((*selected).request.head));
                }
            }
        }
        exchange.retire(life, life::Outcome::Cancelled);
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).ingress));
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).frame));
        }
    }
}

impl<'d, Tag: Copy, H, C, P, B, G, F, K: Copy>
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        credit::raw::Account,
        incoming::raw::Buffered<
            (),
            H,
            flow::raw::Receiver<'d, C, (), (), P, <C::Buffer as flow::raw::Buffer<'d>>::Credit, B>,
            request::Id<'d>,
        >,
        G,
        F,
    >
where
    C: flow::raw::Codec<'d>,
    P: admit::Phase,
    B: admit::Extent,
{
    /// # Safety
    /// The original root is this selected product and may next be read only as Empty.
    pub unsafe fn cancel<L>(input: slot::Occupied<'_, Self>, empty: Tag, life: &mut L)
    where
        L: sequence::Mode<K>,
    {
        let exchange = input.exchange;
        let mut input = ManuallyDrop::new(input.into_uninit());
        let selected = input.get_mut().as_mut_ptr();
        unsafe {
            ptr::addr_of_mut!((*selected).tag).write(empty);
        }
        unsafe { &mut *ptr::addr_of_mut!((*selected).account) }.scope(|ledger| {
            let event = life.body(exchange);
            let body = unsafe { &mut *ptr::addr_of_mut!((*selected).request.body) };
            let loan = unsafe { ledger.bind_mut(body).into_slot() };
            let release = loan.release();
            unsafe {
                ptr::drop_in_place(ptr::addr_of_mut!((*selected).request.head));
            }
            release.discard(event);
        });
        exchange.retire(life, life::Outcome::Cancelled);
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).ingress));
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).account));
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).frame));
        }
    }
}

impl<'d, Tag: Copy, H, P, B, F, K: Copy>
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        (),
        incoming::raw::Buffered<
            (),
            H,
            flow::raw::Receiver<'d, (), (), (), P, (), B>,
            request::Id<'d>,
        >,
        (),
        F,
    >
where
    P: admit::Phase,
    B: admit::Extent,
{
    /// # Safety
    /// The original root is this selected product and may next be read only as Empty.
    pub unsafe fn cancel<L>(input: slot::Occupied<'_, Self>, empty: Tag, life: &mut L)
    where
        L: sequence::Mode<K>,
    {
        let exchange = input.exchange;
        let mut input = ManuallyDrop::new(input.into_uninit());
        let selected = input.get_mut().as_mut_ptr();
        unsafe {
            ptr::addr_of_mut!((*selected).tag).write(empty);
        }
        {
            let event = life.body(exchange);
            let body: slot::Occupied<'_, flow::raw::Receiver<'d, (), (), (), P, (), B>> = unsafe {
                slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.body).cast())
                    .assume_init()
            };
            drop(body);
            unsafe {
                ptr::drop_in_place(ptr::addr_of_mut!((*selected).request.head));
            }
            drop(event);
        }
        exchange.retire(life, life::Outcome::Cancelled);
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).frame));
        }
    }
}

impl<'d, Tag: Copy, H, C: flow::raw::Codec<'d>, K: Copy>
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        (),
        incoming::raw::Buffered<
            (),
            H,
            flow::raw::Receiver<
                'd,
                C,
                (),
                (),
                admit::Finished,
                <C::Buffer as flow::raw::Buffer<'d>>::Parts,
            >,
            request::Id<'d>,
        >,
        (),
        (),
    >
{
    /// # Safety
    /// The original root owns this product and next selects Empty.
    pub unsafe fn cancel_buf<L>(mut input: slot::Occupied<'_, Self>, empty: Tag, life: &mut L)
    where
        L: sequence::Mode<K>,
    {
        let exchange = input.exchange;
        input.get_mut().tag = empty;
        drop(input);
        exchange.retire(life, life::Outcome::Cancelled);
    }
}

unsafe fn route_line<'out, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
    app: Pin<&mut D>,
    source: recv::Buffer,
    consumed: usize,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut D::Request,
    turn: &mut Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    life: &mut L,
    clock: &date::Clock,
    id: conn::Id<'d, ID>,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Dispatch<'d, ID, W, L>,
{
    match line::Request::try_parse(source, D::METHODS) {
        Ok(ControlFlow::Continue(request)) => {
            input.consume_max(consumed);
            app.route_stored(
                request,
                input,
                unsafe { &mut *state },
                turn,
                life,
                clock,
                id,
                native,
            )
        }
        error => {
            drop(error);
            ControlFlow::Break(unsafe {
                turn.reject_line(
                    state,
                    input,
                    Rejection::Close(canned::BAD_REQUEST),
                    native,
                    life,
                    id,
                )
            })
        }
    }
}

type BufferedInput<'d, Tag, Q, K, B, Frame> = Input<
    Tag,
    Context,
    exchange::Id<K, u64>,
    (),
    incoming::raw::Buffered<
        (),
        HeadData<Q, storage::Shared>,
        flow::raw::Receiver<
            'd,
            <Q as route::Schema>::Body,
            (),
            (),
            admit::Open,
            <<Q as route::Schema>::Body as flow::raw::Buffer<'d>>::Parts,
            B,
        >,
        (),
    >,
    <<<Q as route::Schema>::Body as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Ingress,
    Frame,
>;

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

impl<'pool, 'brand, 'store, 'd, const Q: usize, const N: usize, Flat, Domain, Case> Reserve<'d, Q>
    for (
        &'pool mut Scope<'brand, Pin<&'store mut Slab<'d, Flat, N, Domain, slab::Heap>>>,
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

mod execute;
pub(in crate::session::raw) use execute::Execute;

pub trait Seal<'input, 'cursor, 'fresh, const FRESH: bool, Q, H, Line> {
    type Wire: buffer::raw::Source;
    type Head: Borrow<line::Parts>;
    type Source;
    type Backing<'loan>: request::Source;

    fn head(&self) -> &Self::Head;
    fn input(&self) -> crate::View<'_>;
    fn into_parts(self) -> (&'input mut crate::Cursor<'cursor, 'fresh>, Self::Source);
}

impl<'input, 'cursor, 'fresh, Q, H, Line> Seal<'input, 'cursor, 'fresh, true, Q, H, Line>
    for line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>
{
    type Wire = &'input mut crate::Cursor<'cursor, 'fresh>;
    type Head = Self;
    type Source = ();
    type Backing<'loan> = &'loan [u8];

    fn head(&self) -> &Self {
        self
    }

    fn input(&self) -> crate::View<'_> {
        self.owner().view()
    }

    fn into_parts(self) -> (&'input mut crate::Cursor<'cursor, 'fresh>, ()) {
        (self.into_source(), ())
    }
}

impl<'input, 'cursor, 'fresh, Q, H, Line, S> Seal<'input, 'cursor, 'fresh, false, Q, H, Line>
    for (S, &'input mut crate::Cursor<'cursor, 'fresh>)
where
    S: Borrow<line::Parts>,
{
    type Wire = recv::Buffer;
    type Head = S;
    type Source = S;
    type Backing<'loan> = storage::Shared;

    fn head(&self) -> &S {
        &self.0
    }

    fn input(&self) -> crate::View<'_> {
        self.1.view()
    }

    fn into_parts(self) -> (&'input mut crate::Cursor<'cursor, 'fresh>, S) {
        (self.1, self.0)
    }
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

pub trait ReadHead<'input, 'cursor, 'fresh, const FRESH: bool, Q, H, Line>:
    Seal<'input, 'cursor, 'fresh, FRESH, Q, H, Line> + Sized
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

impl<'input, 'cursor, 'fresh, Q, Line> ReadHead<'input, 'cursor, 'fresh, true, Q, Wire, Line>
    for line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>
where
    Q: route::Schema,
{
    type Complete<'loan> = <Wire as Projection<Q>>::Data<&'loan [u8]>;
    type Rejected = ();

    unsafe fn borrowed(
        &self,
        end: NonZero<u32>,
        layout: request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<<Wire as Projection<Q>>::Data<&[u8]>, wire::Failure> {
        unsafe { borrowed_head::<Q>(self.owner().view(), end, layout, params, fields) }
    }

    unsafe fn retained(
        &self,
        end: NonZero<u32>,
        layout: request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<<Wire as Projection<Q>>::Data<storage::Shared>, wire::Failure> {
        unsafe { retained_head::<Q>(self.owner().view(), end, layout, params, fields) }
    }

    unsafe fn complete<'loan>(
        _: (),
        input: crate::View<'loan>,
        end: NonZero<u32>,
        layout: request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<Self::Complete<'loan>, Rejected<(), wire::Failure>> {
        unsafe { borrowed_head::<Q>(input, end, layout, params, fields) }
            .map_err(|error| Rejected::new((), error))
    }
}

impl<'input, 'cursor, 'fresh, Q, Line> ReadHead<'input, 'cursor, 'fresh, false, Q, Wire, Line>
    for (
        line::Request<recv::Buffer>,
        &'input mut crate::Cursor<'cursor, 'fresh>,
    )
where
    Q: route::Schema,
{
    type Complete<'loan> = <Wire as Projection<Q>>::Data<storage::Shared>;
    type Rejected = storage::Shared;

    unsafe fn borrowed(
        &self,
        end: NonZero<u32>,
        layout: request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<<Wire as Projection<Q>>::Data<&[u8]>, wire::Failure> {
        unsafe {
            borrowed_head::<Q>(
                crate::View::Buffered(self.0.view()),
                end,
                layout,
                params,
                fields,
            )
        }
    }

    unsafe fn retained(
        &self,
        end: NonZero<u32>,
        layout: request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<<Wire as Projection<Q>>::Data<storage::Shared>, wire::Failure> {
        unsafe {
            retained_head::<Q>(
                crate::View::Buffered(self.0.view()),
                end,
                layout,
                params,
                fields,
            )
        }
    }

    unsafe fn complete<'loan>(
        source: line::Request<recv::Buffer>,
        _: crate::View<'loan>,
        end: NonZero<u32>,
        layout: request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<Self::Complete<'loan>, Rejected<storage::Shared, wire::Failure>> {
        use sark_core::request;

        let owner = source
            .into_source()
            .freeze()
            .project(0..end.get() as usize)
            .map_err(|rejected| {
                let (owner, error) = rejected.into_parts();
                Rejected::new(owner, wire::Failure::Input(InputError::Range(error)))
            })?;
        unsafe { request::raw::Parsed::try_bind(owner, layout, params, fields) }.map_err(
            |rejected| {
                let (owner, error) = rejected.into_parts();
                Rejected::new(owner, wire::Failure::Bind(error))
            },
        )
    }
}

impl<'input, 'cursor, 'fresh, const FRESH: bool, Q, T, Line, O>
    ReadHead<'input, 'cursor, 'fresh, FRESH, Q, Values<T>, Line> for O
where
    Q: route::Schema<Frame = proof::Maybe, RawParams = ()>,
    T: From<Q::RawHeaders> + Copy,
    O: Seal<'input, 'cursor, 'fresh, FRESH, Q, Values<T>, Line>,
{
    type Complete<'loan> = Values<T, Self::Source>;
    type Rejected = ();

    unsafe fn borrowed(
        &self,
        _: NonZero<u32>,
        _: request::Layout,
        _: (),
        fields: Q::RawHeaders,
    ) -> Result<T, wire::Failure> {
        Ok(T::from(fields))
    }

    unsafe fn retained(
        &self,
        _: NonZero<u32>,
        _: request::Layout,
        _: (),
        fields: Q::RawHeaders,
    ) -> Result<T, wire::Failure> {
        Ok(T::from(fields))
    }

    unsafe fn complete<'loan>(
        source: Self::Source,
        _: crate::View<'loan>,
        _: NonZero<u32>,
        _: request::Layout,
        _: (),
        fields: Q::RawHeaders,
    ) -> Result<Self::Complete<'loan>, Rejected<(), wire::Failure>> {
        Ok(Values {
            value: T::from(fields),
            owner: source,
        })
    }
}

/// # Safety
/// Layout and fields belong to this unchanged admitted head prefix.
unsafe fn borrowed_head<Q: route::Schema>(
    input: crate::View<'_>,
    end: NonZero<u32>,
    layout: request::Layout,
    params: Q::RawParams,
    fields: Q::RawHeaders,
) -> Result<<Wire as Projection<Q>>::Data<&[u8]>, wire::Failure> {
    use sark_core::request;

    let wire = input
        .try_get(0..end.get() as usize)
        .map_err(|error| wire::Failure::Input(InputError::Range(error)))?;
    unsafe { request::raw::Parsed::try_bind(wire.as_slice(), layout, params, fields) }
        .map_err(|rejected| wire::Failure::Bind(rejected.discard()))
}

/// # Safety
/// Layout and fields belong to this unchanged admitted head prefix.
unsafe fn retained_head<Q: route::Schema>(
    input: crate::View<'_>,
    end: NonZero<u32>,
    layout: request::Layout,
    params: Q::RawParams,
    fields: Q::RawHeaders,
) -> Result<<Wire as Projection<Q>>::Data<storage::Shared>, wire::Failure> {
    use o3::buffer::Residency as _;
    use sark_core::request;

    let owner = match input
        .try_get(0..end.get() as usize)
        .map_err(|error| wire::Failure::Input(InputError::Range(error)))?
    {
        crate::View::Buffered(view)
            if view.resident().saturating_sub(view.len()) > ingress::PAGE_BYTES =>
        {
            storage::Shared::try_copy(view.as_slice())
                .map_err(|error| wire::Failure::Input(InputError::Storage(error)))?
        }
        input => input.try_retain().map_err(wire::Failure::Input)?,
    };
    unsafe { request::raw::Parsed::try_bind(owner, layout, params, fields) }
        .map_err(|rejected| wire::Failure::Bind(rejected.discard()))
}

pub trait Check<'d, State, G: guard::Guard<State>, Method> {
    const ACTIVE: bool;

    fn check<'req>(
        &'req self,
        method: Method,
        app: &'req State,
    ) -> ControlFlow<G::Reply<'req, 'd, ()>, ()>
    where
        'd: 'req,
        State: 'req,
        Method: 'req;
}

impl<'d, Source, State> Check<'d, State, (), ()> for Source {
    const ACTIVE: bool = false;

    fn check<'req>(&'req self, _: (), _: &'req State) -> ControlFlow<Infallible, ()>
    where
        'd: 'req,
        State: 'req,
    {
        ControlFlow::Continue(())
    }
}

impl<'d, 'method, S, P, State, G> Check<'d, State, G, &'method method::Method>
    for line::Request<S, P>
where
    S: buffer::raw::Source,
    P: Borrow<line::Parts>,
    G: guard::Guard<State>,
{
    const ACTIVE: bool = true;

    fn check<'req>(
        &'req self,
        method: &'method method::Method,
        app: &'req State,
    ) -> ControlFlow<G::Reply<'req, 'd, ()>, ()>
    where
        'd: 'req,
        State: 'req,
        'method: 'req,
    {
        let form = match self.plan().form() {
            target::Form::Origin | target::Form::Absolute => request::Form::Path,
            target::Form::Authority => request::Form::Authority,
            target::Form::Asterisk => request::Form::Asterisk,
        };
        G::check::<()>(
            guard::Head::from_parts(method, form, self.path(), self.authority()),
            app,
        )
    }
}

unsafe fn finish_guard<'out, 'a, 'w, 'd: 'a + 'w, Root, Activity, Switch, ID, W, F, M, L, Source>(
    state: *mut Root,
    turn: &mut Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    consumed: usize,
    source: Source,
    written: Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
        Full<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
        (Infallible, Infallible),
    >,
) -> session::Completion
where
    ID: Identity,
    W: Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: session::Request,
    Activity: self::Activity,
    Switch: switch::Engine<'d>,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    let exchange = life.open(&mut turn.writer.output.session, id);
    life.observe(life::Event::HeadAdmitted(exchange));
    match written {
        Written::Inline(native) => {
            session::commit_inline(
                life,
                &mut turn.writer.output.session,
                exchange,
                &mut turn.writer.capture,
            );
            unsafe {
                guard_empty::<0, Root, Activity, Switch, ID, W, F, M, L, Source>(
                    state,
                    turn,
                    input,
                    life,
                    id,
                    exchange,
                    consumed,
                    source,
                    native,
                    [],
                )
            }
        }
        Written::Fixed(native, body) => {
            session::commit_fixed(
                life,
                &mut turn.writer.output.session,
                exchange,
                &mut turn.writer.capture,
                &body,
            );
            unsafe {
                guard_empty::<1, Root, Activity, Switch, ID, W, F, M, L, Source>(
                    state,
                    turn,
                    input,
                    life,
                    id,
                    exchange,
                    consumed,
                    source,
                    native,
                    [body],
                )
            }
        }
        Written::External(native) => {
            match Capture::<dispatch::Sync>::record(&mut turn.writer.capture) {
                None => unsafe {
                    guard_external(
                        state, turn, input, life, id, exchange, consumed, source, native,
                    )
                },
                Some(record) => {
                    let fact = take(record);
                    session::copied(life, exchange, fact);
                    let (native, len, charge) = write::raw::Output::measure(native);
                    let linked = match fact {
                        Record::Linked => charge,
                        Record::Copied(_) | Record::None => Default::default(),
                    };
                    life.commit_link(
                        &mut turn.writer.output.session,
                        exchange,
                        len,
                        charge,
                        linked,
                    );
                    unsafe {
                        guard_external(
                            state, turn, input, life, id, exchange, consumed, source, native,
                        )
                    }
                }
            }
        }
        Written::Stream(_, (never, _)) => match never {},
        Written::Rejected(mut native, error) => {
            exchange.retire(life, life::Outcome::Rejected);
            life.diagnostic(&error);
            turn.writer.output.reason = Some(error.body());
            drop(source);
            native.get_mut().truncate(turn.writer.checkpoint);
            turn.writer.capture = Default::default();
            unsafe { turn.idle(state, input, native, life, id) }
        }
    }
}

unsafe fn guard_empty<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    const N: usize,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
    Source,
>(
    state: *mut Root,
    turn: &mut Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    consumed: usize,
    source: Source,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
    body: [fixed::Body<'d>; N],
) -> session::Completion
where
    ID: Identity,
    W: Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: session::Request,
    Activity: self::Activity,
    Switch: switch::Engine<'d>,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    const {
        assert!(N <= 1);
    }
    exchange.retire(life, life::Outcome::Rejected);
    if let Err(error) = input.advance(consumed) {
        turn.receive.ranges.clear();
        let error = wire::Failure::Input(error);
        life.diagnostic(&error);
        turn.writer.output.reason = Some(error.body());
        drop(source);
        native.get_mut().truncate(turn.writer.checkpoint);
        turn.writer.capture = Default::default();
        return unsafe { turn.idle(state, input, native, life, id) };
    }
    turn.receive.ranges.clear();
    turn.writer.connection = Connection::Close;
    drop(source);
    turn.writer.capture = Default::default();
    if N == 1 && Sink::write_slice(&mut native.get_mut().header(), body[0].as_slice()).is_err() {
        return turn.complete(input, write::raw::Output::stage(native, body[0]), life, id);
    }
    unsafe { turn.idle(state, input, native, life, id) }
}

unsafe fn guard_external<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
    Source,
    const MEASURED: bool,
>(
    state: *mut Root,
    turn: &mut Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    consumed: usize,
    source: Source,
    native: Full<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M, MEASURED>,
) -> session::Completion
where
    ID: Identity,
    W: Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: session::Request,
    Activity: self::Activity,
    Switch: switch::Engine<'d>,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    exchange.retire(life, life::Outcome::Rejected);
    if let Err(error) = input.advance(consumed) {
        turn.receive.ranges.clear();
        let error = wire::Failure::Input(error);
        life.diagnostic(&error);
        turn.writer.output.reason = Some(error.body());
        drop(source);
        let mut native = write::raw::Output::clear(native);
        native.get_mut().truncate(turn.writer.checkpoint);
        turn.writer.capture = Default::default();
        return unsafe { turn.idle(state, input, native, life, id) };
    }
    turn.receive.ranges.clear();
    turn.writer.connection = Connection::Close;
    drop(source);
    turn.writer.capture = Default::default();
    turn.complete(input, native, life, id)
}

unsafe fn reject_head<'out, 'a, 'w, 'd: 'a + 'w, Root, Activity, Switch, ID, W, F, M, L, S, E, A>(
    state: *mut Root,
    turn: &mut Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    source: S,
    error: head::Error<E, A>,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
>
where
    ID: Identity,
    W: Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: session::Request,
    Activity: self::Activity,
    Switch: switch::Engine<'d>,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    wire::Failure: From<A>,
{
    use head::Error;
    let exchange = life.open(&mut turn.writer.output.session, id);
    let reason = match error {
        Error::Storage(cause) => {
            Rejection::Failed(wire::Failure::Input(InputError::Storage(cause)))
        }
        Error::Admission(cause) => Rejection::Failed(cause.into()),
        Error::UnsupportedTransferEncoding => Rejection::Close(canned::NOT_IMPLEMENTED),
        _ => Rejection::Close(canned::BAD_REQUEST),
    };
    session::reject::<_, _, true>(life, exchange, reason, &mut turn.writer.output.reason);
    drop(source);
    native.get_mut().truncate(turn.writer.checkpoint);
    turn.writer.capture = Default::default();
    ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) })
}

/// # Safety
/// State is empty and admits Value<Tag, Header<Storage's exact fields>> at its base.
unsafe fn read_fresh_head<const NEGOTIATE: bool, Tag: Copy, Root, Q, H, Line, A>(
    state: &mut Root,
    head_tag: Tag,
    line: &line::Request<&[u8], &line::Parts>,
    input: crate::View<'_>,
    fields: &mut Q::RawHeaders,
    permit: &mut A,
    canon: &mut Fields,
    flags: &mut Flags,
    params: Q::RawParams,
) -> Result<Option<field::End>, head::Error<Q::Error, A::Error>>
where
    Q: route::Schema,
    H: wire::raw::Storage<Q, Line>,
    A: head::Admission + Copy,
{
    use head::Error;
    let mut cursor = field::Cursor::after(line, 128).map_err(Error::Syntax)?;
    let end = field::read::<Q, A, NEGOTIATE>(
        fields,
        permit,
        canon,
        flags,
        &mut cursor,
        input.as_slice(),
        line.version(),
    )?;
    if end.is_some() {
        return Ok(end);
    }
    let source: H::Source = if H::CAPTURE_WIRE {
        let capacity = match NonZero::new(input.as_slice().len()) {
            Some(capacity) => capacity,
            None => NonZero::<usize>::MIN,
        };
        let source: line::Request<recv::Buffer> = line.try_snapshot(capacity)?;
        source.into()
    } else {
        TryFrom::try_from((line, NonZero::<usize>::MIN))
            .map_err(Into::<storage::AllocError>::into)?
    };
    let mut token = <<H as wire::raw::Storage<Q, Line>>::Token as Default>::default();
    if let Err(error) = <H as wire::raw::Storage<Q, Line>>::pending::<A::Error>(
        &mut token,
        input.as_slice(),
        0,
        cursor.field_start(),
    ) {
        drop(source);
        drop(token);
        return Err(error);
    }
    let selected = ptr::from_mut(state).cast::<Value<
        Tag,
        Header<
            <H as wire::raw::Storage<Q, Line>>::Source,
            <H as wire::raw::Storage<Q, Line>>::Token,
            Q::RawHeaders,
            A,
            Q::RawParams,
            Flags,
        >,
    >>();
    unsafe {
        ptr::addr_of_mut!((*selected).value).write(Header {
            source,
            token,
            raw: *fields,
            admission: *permit,
            canonical: *canon,
            flags: *flags,
            cursor,
            params,
        });
        ptr::addr_of_mut!((*selected).tag).write(head_tag);
    }
    Ok(None)
}

/// # Safety
/// The selected layout owns exactly the fields initialized and released by this operation.
pub unsafe trait Buffering<'d, Q: route::Schema>: Sized {
    type Codec: flow::raw::Codec<'d>;
    type Fields;
    type Id: Copy;
    type Account;
    type Parts: Default;
    type Work<Tag: Copy>: Copy;

    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: slot::Occupied<
            'root,
            <<Self::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Ingress,
        >,
        head: HeadData<Q, storage::Shared>,
        scan: <<Self::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Scan,
        track: admit::Track<admit::Open, B>,
        response: Context,
        exchange: exchange::Id<K, u64>,
        id: Self::Id,
        frame: Frame,
        empty: Tag,
        next_tag: Tag,
        work_tag: Self::Work<Tag>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence;
}

type BufferedSlot<'d, Q, P, Tag, K, B, Frame> =
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        <P as Buffering<'d, Q>>::Account,
        incoming::raw::Buffered<
            (),
            <P as Buffering<'d, Q>>::Fields,
            flow::raw::Receiver<
                'd,
                <P as Buffering<'d, Q>>::Codec,
                (),
                (),
                admit::Open,
                <P as Buffering<'d, Q>>::Parts,
                B,
            >,
            <P as Buffering<'d, Q>>::Id,
        >,
        <<<P as Buffering<'d, Q>>::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<
            'd,
        >>::Ingress,
        Frame,
    >;

unsafe impl<'d, Q, T, IKey> Buffering<'d, Q>
    for Input<
        T,
        Context,
        exchange::Id<IKey, u64>,
        (),
        incoming::raw::Buffered<
            (),
            HeadData<Q, storage::Shared>,
            flow::raw::Receiver<
                'd,
                Q::Body,
                (),
                (),
                admit::Open,
                <Q::Body as flow::raw::Buffer<'d>>::Parts,
            >,
            (),
        >,
        <Q::Body as flow::raw::Buffer<'d>>::Ingress,
        (),
    >
where
    Q: route::Schema,
{
    type Codec = Q::Body;
    type Fields = HeadData<Q, storage::Shared>;
    type Id = ();
    type Account = ();
    type Parts = <Q::Body as flow::raw::Buffer<'d>>::Parts;
    type Work<Tag: Copy> = ();

    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: slot::Occupied<
            'root,
            <<Self::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Ingress,
        >,
        head: HeadData<Q, storage::Shared>,
        scan: <<Self::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Scan,
        track: admit::Track<admit::Open, B>,
        response: Context,
        exchange: exchange::Id<K, u64>,
        _id: Self::Id,
        frame: Frame,
        empty: Tag,
        next_tag: Tag,
        _work: Self::Work<Tag>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence,
    {
        let fields = head;
        let mut event = event;
        use body::Intake;
        let output = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.body).cast())
        };
        let receiver =
            flow::raw::Receiver::<'d, Self::Codec, (), (), admit::Open, Self::Parts, B>::start(
                output, scan, track,
            );
        drop(receiver.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).request.head).write(fields);
            ptr::addr_of_mut!((*selected).response).write(response);
            ptr::addr_of_mut!((*selected).exchange).write(exchange);
            ptr::addr_of_mut!((*selected).request.tag).write(());
            ptr::addr_of_mut!((*selected).request.prefix).write(());
            ptr::addr_of_mut!((*selected).account).write(());
            ptr::addr_of_mut!((*selected).frame).write(frame);
        }
        drop(pages.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).tag).write(next_tag);
        }
        let Input {
            tag,
            request: incoming::raw::Buffered {
                head: fields, body, ..
            },
            ingress,
            ..
        } = unsafe { &mut *selected };
        if <Q::Body as flow::raw::Buffer<'d>>::INTAKE == Intake::Retain {
            if let Err(error) =
                flow::raw::Ingress::<'d, Q::Body>::append_to(ingress, body, &mut event)
            {
                let failure = match error {
                    flow::PushError::Body(error) => wire::Failure::Admission(error),
                    flow::PushError::Codec(rejected) => {
                        let (source, error) = rejected.into_parts();
                        drop(source);
                        wire::Failure::Assembly(error)
                    }
                };
                unsafe {
                    abandon_buffered(tag, empty, fields, body, &mut event);
                    ptr::drop_in_place(ingress);
                }
                return Err(Rejection::Failed(failure));
            }
        }
        Ok(())
    }
}

unsafe impl<'d, Q, T, IKey> Buffering<'d, Q>
    for Input<
        T,
        Context,
        exchange::Id<IKey, u64>,
        credit::raw::Account,
        incoming::raw::Buffered<(), Q::Fields, flow::raw::Receiver<'d, Q::Codec>, request::Id<'d>>,
        <<Q::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Ingress,
        (),
    >
where
    Q: route::Own<'d>,
{
    type Codec = Q::Codec;
    type Fields = Q::Fields;
    type Id = request::Id<'d>;
    type Account = credit::raw::Account;
    type Parts = <<Q::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Credit;
    type Work<Tag: Copy> = Tag;

    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: slot::Occupied<
            'root,
            <<Self::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Ingress,
        >,
        head: HeadData<Q, storage::Shared>,
        scan: <<Self::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Scan,
        track: admit::Track<admit::Open, B>,
        response: Context,
        exchange: exchange::Id<K, u64>,
        id: Self::Id,
        frame: Frame,
        empty: Tag,
        next_tag: Tag,
        work_tag: Self::Work<Tag>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence,
    {
        let fields = Q::fields(head, id)
            .map_err(|error| Rejection::Close(wire::Failure::Route(Q::reject(error)).body()))?;
        let output = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.body).cast())
        };
        let receiver = match <Q::Codec as flow::raw::Codec<'d>>::start::<(), (), Self::Parts, B>(
            output, id, scan, track,
        ) {
            Ok(receiver) => receiver,
            Err(error) => {
                let reason =
                    wire::Failure::Route(<Q::Codec as flow::raw::Codec<'d>>::reject_init(&error))
                        .body();
                drop(error);
                drop(fields);
                return Err(Rejection::Close(reason));
            }
        };
        drop(receiver.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).request.head).write(fields);
            ptr::addr_of_mut!((*selected).response).write(response);
            ptr::addr_of_mut!((*selected).exchange).write(exchange);
            ptr::addr_of_mut!((*selected).request.tag).write(());
            ptr::addr_of_mut!((*selected).request.prefix).write(id);
            ptr::addr_of_mut!((*selected).account).write(credit::raw::Account::new());
            ptr::addr_of_mut!((*selected).frame).write(frame);
        }
        drop(pages.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).tag).write(next_tag);
        }
        let Input {
            tag,
            request: incoming::raw::Buffered {
                head: fields, body, ..
            },
            account,
            ingress,
            ..
        } = unsafe { &mut *selected };
        account.scope(|mut ledger| {
            let mut event = event;
            let limits = credit::Limits::new(body.bound(), body::DEFAULT_MAX_REQUEST_CHUNKS);
            let mut loan = unsafe { ledger.bind_mut(&mut *body) };
            let reason =
                match flow::raw::Ingress::<'d, <Q::Codec as flow::raw::Codec<'d>>::Buffer>::push_to(
                    ingress,
                    &mut loan,
                    &mut ledger,
                    &mut event,
                    limits,
                    limits,
                ) {
                    Err(flow::PushError::Body(error)) => wire::Failure::task_body(error),
                    Err(flow::PushError::Codec(rejected)) => {
                        let (owner, error) = rejected.into_parts();
                        drop(owner);
                        wire::Failure::Route(<Q::Codec as flow::raw::Codec<'d>>::reject_push(
                            &error,
                        ))
                        .body()
                    }
                    Ok(()) => {
                        if BUILD {
                            let loan = unsafe { ledger.bind_mut(&mut *body) };
                            match flow::raw::Codec::poll_open(
                                loan,
                                &mut ledger,
                                &mut event,
                                body::DEFAULT_BUILD_STEP_BUDGET,
                            ) {
                                Poll::Pending => {
                                    *tag = work_tag;
                                    return Ok(());
                                }
                                Poll::Ready(Ok(())) => return Ok(()),
                                Poll::Ready(Err(error)) => wire::Failure::Route(
                                    <Q::Codec as flow::raw::Codec<'d>>::reject(&error),
                                )
                                .body(),
                            }
                        } else {
                            return Ok(());
                        }
                    }
                };
            *tag = empty;
            let loan = unsafe { ledger.bind_mut(&mut *body).into_slot() };
            let release = loan.release();
            unsafe {
                ptr::drop_in_place(fields);
            }
            let reason = match release.try_abandon(&mut ledger, event) {
                Ok(()) => reason,
                Err(error) => wire::Failure::task_credit(error),
            };
            unsafe {
                ptr::drop_in_place(ingress);
            }
            Err(Rejection::Close(reason))
        })
    }
}

unsafe impl<'d, Q, T, IKey> Buffering<'d, Q>
    for Input<
        T,
        Context,
        exchange::Id<IKey, u64>,
        (),
        incoming::raw::Buffered<(), Q::Fields, flow::raw::Receiver<'d, ()>, request::Id<'d>>,
        (),
        (),
    >
where
    Q: route::Own<'d, Codec = ()>,
{
    type Codec = ();
    type Fields = Q::Fields;
    type Id = request::Id<'d>;
    type Account = ();
    type Parts = ();
    type Work<Tag: Copy> = ();

    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: slot::Occupied<
            'root,
            <<Self::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Ingress,
        >,
        head: HeadData<Q, storage::Shared>,
        scan: <<Self::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Scan,
        track: admit::Track<admit::Open, B>,
        response: Context,
        exchange: exchange::Id<K, u64>,
        id: Self::Id,
        frame: Frame,
        _empty: Tag,
        next_tag: Tag,
        _work: Self::Work<Tag>,
        event: E,
    ) -> Result<(), Rejection<'d>>
    where
        B: admit::Extent,
        E: credit::Evidence,
    {
        let fields = Q::fields(head, id)
            .map_err(|error| Rejection::Close(wire::Failure::Route(Q::reject(error)).body()))?;
        let output = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.body).cast())
        };
        let receiver =
            flow::raw::Receiver::<'d, Self::Codec, (), (), admit::Open, Self::Parts, B>::start(
                output, scan, track,
            );
        drop(receiver.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).request.head).write(fields);
            ptr::addr_of_mut!((*selected).response).write(response);
            ptr::addr_of_mut!((*selected).exchange).write(exchange);
            ptr::addr_of_mut!((*selected).request.tag).write(());
            ptr::addr_of_mut!((*selected).request.prefix).write(id);
            ptr::addr_of_mut!((*selected).account).write(());
            ptr::addr_of_mut!((*selected).frame).write(frame);
        }
        drop(pages.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).tag).write(next_tag);
        }
        drop(event);
        Ok(())
    }
}

unsafe fn abandon_buffered<
    'd,
    Tag: Copy,
    H,
    C: flow::raw::Buffer<'d>,
    B: admit::Extent,
    E: credit::Evidence,
>(
    tag: &mut Tag,
    empty: Tag,
    fields: &mut H,
    body: &mut flow::raw::Receiver<
        'd,
        C,
        (),
        (),
        admit::Open,
        <C as flow::raw::Buffer<'d>>::Parts,
        B,
    >,
    event: &mut E,
) {
    use body::{Intake, credit::Disposition};
    use flow::raw::Receiver;
    *tag = empty;
    let owner: slot::Occupied<
        '_,
        Receiver<'d, C, (), (), admit::Open, <C as flow::raw::Buffer<'d>>::Parts, B>,
    > = unsafe { slot::raw::Vacant::new(&mut *ptr::from_mut(body).cast()).assume_init() };
    if <C as flow::raw::Buffer<'d>>::INTAKE == Intake::Scan {
        unsafe {
            ptr::drop_in_place(fields);
        }
        drop(owner);
    } else {
        let amount = owner.retained();
        drop(owner);
        amount.released(event, Disposition::Discarded);
        unsafe {
            ptr::drop_in_place(fields);
        }
    }
}

/// # Safety
/// selected is the completed Parts Input, and body_len is its parser's exact length.
unsafe fn complete_parts<
    'slot,
    'out,
    'a,
    'w,
    'd: 'slot + 'a + 'w,
    Tag: Copy,
    B: admit::Extent,
    Frame,
    Q: route::Schema,
    ID,
    W,
    F,
    M,
    L,
>(
    mut storage: slot::raw::Vacant<'slot, BufferedInput<'d, Tag, Q, conn::Id<'d, ID>, B, Frame>>,
    body_len: usize,
    life: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    empty: Tag,
    deferred: &mut Option<fixed::Body<'d>>,
    mark: usize,
    capture: &mut L::Response,
    native: &mut Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
) -> Option<
    slot::Occupied<
        'slot,
        flow::raw::Receiver<
            'd,
            Q::Body,
            (),
            (),
            admit::Buffered,
            <Q::Body as flow::raw::Buffer<'d>>::Parts,
        >,
    >,
>
where
    ID: Identity,
    W: Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    let selected = storage.get_mut().as_mut_ptr();
    drop(storage);

    let Input {
        tag,
        request: incoming::raw::Buffered {
            head: fields, body, ..
        },
        ingress,
        ..
    } = unsafe { &mut *selected };
    life.observe(life::Event::InputFinished(exchange));
    *tag = empty;
    let owner: slot::Occupied<
        '_,
        flow::raw::Receiver<
            'd,
            Q::Body,
            (),
            (),
            admit::Open,
            <Q::Body as flow::raw::Buffer<'d>>::Parts,
            B,
        >,
    > = unsafe { slot::raw::Vacant::new(&mut *ptr::from_mut(body).cast()).assume_init() };
    let body = match flow::raw::Receiver::buffer(owner, body_len) {
        Ok(body) => body,
        Err(rejected) => {
            let (owner, error) = rejected.into_parts();
            let amount = owner.retained();
            drop(owner);
            if <Q::Body as flow::raw::Buffer<'d>>::INTAKE != body::Intake::Scan {
                amount.released(&mut life.body(exchange), credit::Disposition::Discarded);
            }
            session::reject::<_, _, false>(
                life,
                exchange,
                Rejection::Failed(wire::Failure::Admission(error)),
                deferred,
            );
            unsafe {
                ptr::drop_in_place(fields);
            }
            unsafe {
                ptr::drop_in_place(ingress);
            }
            native.get_mut().truncate(mark);
            *capture = Default::default();
            return None;
        }
    };
    unsafe {
        ptr::drop_in_place(ingress);
    }
    let amount = body.retained();
    if <Q::Body as flow::raw::Buffer<'d>>::INTAKE != body::Intake::Scan {
        amount.released(&mut life.body(exchange), credit::Disposition::Admitted);
    }
    Some(body)
}

pub trait Dispatch<'d, ID, W, L>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    type Request: session::Request;
    type Activity: self::Activity;
    type Switch: switch::Engine<'d>;
    type Frame: data::raw::Payload<'d> + 'd;
    type Mode: exec::Mode;
    const METHODS: u8;

    fn dispatch<'out, 'a, 'w>(
        self: Pin<&mut Self>,
        input: &mut crate::Cursor<'_, '_>,
        state: &mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w;

    fn route<'input, 'cursor, 'fresh, 'out, 'a, 'w>(
        self: Pin<&mut Self>,
        request: line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>,
        state: &mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w;

    fn route_stored<'out, 'a, 'w>(
        self: Pin<&mut Self>,
        request: line::Request<recv::Buffer>,
        input: &mut crate::Cursor<'_, '_>,
        state: &mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w;

    type Task;
    type Quotas;

    fn poll_slot<const ACTIVATE: bool>(
        member: slab::raw::Anchored<'_, Self::Task, ID>,
        output: &mut Response<'d, Self::Activity, L::Session>,
        quotas: &mut Self::Quotas,
        life: &mut L,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<
            '_,
            '_,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
        driver: &mut driver::Local<'d>,
        polling: bool,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    ) -> ControlFlow<()>;

    fn audit_input(state: &Self::Request) -> (usize, usize, usize);
    fn audit_active(active: &Self::Activity) -> (usize, usize);

    fn cancel_input(state: &mut Self::Request, life: &mut L);

    fn cancel_slot(
        member: slab::raw::Anchored<'_, Self::Task, ID>,
        active: &mut Self::Activity,
        quotas: &mut Self::Quotas,
        life: &mut L,
        exchange: Option<exchange::Id<conn::Id<'d, ID>, u64>>,
    );

    fn poll<const ACTIVATE: bool>(
        self: Pin<&mut Self>,
        output: &mut Response<'d, Self::Activity, L::Session>,
        life: &mut L,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<
            '_,
            '_,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
        driver: &mut driver::Local<'d>,
        polling: bool,
    ) -> ControlFlow<()>;

    fn cancel(
        self: Pin<&mut Self>,
        output: &mut Response<'d, Self::Activity, L::Session>,
        life: &mut L,
        id: conn::Id<'d, ID>,
    );

    /// # Safety
    /// State is the original Line variant with the supplied tag and Value layout.
    unsafe fn line<'out, 'a, 'w, Tag: Copy>(
        self: Pin<&mut Self>,
        empty: Tag,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        L::TransportTag: 'd,
        Self: Sized,
    {
        let selected = state.cast::<Value<Tag, recv::Buffer>>();
        let Value { tag, value: source } = unsafe { &mut *selected };
        let reason = 'read: {
            let fragment = match fragment(source.as_ref(), input.as_ref()) {
                Ok(fragment) => fragment,
                Err(error) => break 'read error,
            };
            match extend(source, fragment) {
                Err(error) => error,
                Ok(false) => {
                    return ControlFlow::Break(unsafe {
                        turn.pause_head(state, input, native, life, id)
                    });
                }
                Ok(true) => {
                    let consumed = fragment.len();
                    *tag = empty;
                    let source = unsafe { ptr::read(source) };
                    return unsafe {
                        route_line(
                            self, source, consumed, input, state, turn, life, clock, id, native,
                        )
                    };
                }
            }
        };
        *tag = empty;
        unsafe {
            ptr::drop_in_place(source);
        }
        ControlFlow::Break(unsafe { turn.reject_line(state, input, reason, native, life, id) })
    }

    /// # Safety
    /// State is the original Prefix variant with this tag and Value layout.
    unsafe fn prefix<'out, 'a, 'w, Tag: Copy>(
        self: Pin<&mut Self>,
        empty: Tag,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        L::TransportTag: 'd,
        Self: Sized,
    {
        let selected = state.cast::<Value<Tag, Prefix>>();
        let Value { tag, value: prefix } = unsafe { &mut *selected };
        let bytes = prefix.as_ref();
        let reason = 'read: {
            if line::try_partial(bytes).is_err() {
                break 'read Rejection::Close(canned::BAD_REQUEST);
            }
            let fragment = match fragment(bytes, input.as_ref()) {
                Ok(fragment) => fragment,
                Err(error) => break 'read error,
            };
            let capacity =
                NonZero::new(bytes.len() + fragment.len()).unwrap_or(NonZero::<usize>::MIN);
            let mut source = match recv::Buffer::try_copy(bytes, capacity) {
                Ok(source) => source,
                Err(error) => {
                    break 'read Rejection::Failed(wire::Failure::Input(InputError::Storage(
                        error,
                    )));
                }
            };
            match extend(&mut source, fragment) {
                Err(error) => {
                    drop(source);
                    error
                }
                Ok(done) => {
                    let consumed = fragment.len();
                    *tag = empty;
                    unsafe {
                        ptr::drop_in_place(prefix);
                    }
                    if done {
                        return unsafe {
                            route_line(
                                self, source, consumed, input, state, turn, life, clock, id, native,
                            )
                        };
                    }
                    session::Request::pending_line(unsafe { &mut *state }, source);
                    return ControlFlow::Break(unsafe {
                        turn.pause_head(state, input, native, life, id)
                    });
                }
            }
        };
        *tag = empty;
        unsafe {
            ptr::drop_in_place(prefix);
        }
        ControlFlow::Break(unsafe { turn.reject_line(state, input, reason, native, life, id) })
    }

    /// # Safety
    /// Empty State has the selected Cold layout and tag.
    unsafe fn cold<'out, 'a, 'w, Tag: Copy>(
        request: line::Request<&mut crate::Cursor<'_, '_>>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        unrouted: Tag,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        Self: Sized,
    {
        let header = Cold::try_new(&request.request());
        let input = request.into_source();
        let header = match header {
            Ok(header) => header,
            Err(error) => {
                return unsafe {
                    reject_cold::<ID, W, L, Self>(state, turn, input, life, id, error, native)
                };
            }
        };
        unsafe {
            cold_new::<Tag, ID, W, L, Self>(
                header, 0, input, state, turn, life, id, unrouted, native,
            )
        }
    }

    /// # Safety
    /// Empty State has the selected Cold layout and tag.
    unsafe fn cold_stored<'out, 'a, 'w, Tag: Copy>(
        request: line::Request<recv::Buffer>,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        unrouted: Tag,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        Self: Sized,
    {
        let header = Cold::try_new(&request.request());
        drop(request);
        let header = match header {
            Ok(header) => header,
            Err(error) => {
                return unsafe {
                    reject_cold::<ID, W, L, Self>(state, turn, input, life, id, error, native)
                };
            }
        };
        let base = header.cursor.next();
        unsafe {
            cold_new::<Tag, ID, W, L, Self>(
                header, base, input, state, turn, life, id, unrouted, native,
            )
        }
    }

    /// # Safety
    /// State is the original initialized Cold value with the selected Empty tag.
    unsafe fn cold_resume<'out, 'a, 'w, Tag: Copy>(
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        empty: Tag,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        Self: Sized,
    {
        let selected = state.cast::<Value<Tag, Cold>>();
        let Value { tag, value: header } = unsafe { &mut *selected };
        let base = header.cursor.next();
        match header.read(input.as_ref(), base) {
            Err(error) => {
                *tag = empty;
                unsafe {
                    ptr::drop_in_place(header);
                }
                unsafe {
                    reject_cold::<ID, W, L, Self>(state, turn, input, life, id, error, native)
                }
            }
            Ok(None) => {
                ControlFlow::Break(unsafe { turn.pause_head(state, input, native, life, id) })
            }
            Ok(Some(_)) => {
                *tag = empty;
                let header = unsafe { ptr::read(header) };
                unsafe {
                    finish_cold::<ID, W, L, Self>(header, input, state, turn, life, id, native)
                }
            }
        }
    }
}

unsafe fn cold_new<'out, 'a, 'w, 'd: 'a + 'w, Tag: Copy, ID, W, L, D>(
    mut header: Cold,
    base: usize,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut D::Request,
    turn: &mut Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    unrouted: Tag,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: Dispatch<'d, ID, W, L>,
{
    match header.read(input.as_ref(), base) {
        Err(error) => {
            drop(header);
            unsafe { reject_cold::<ID, W, L, D>(state, turn, input, life, id, error, native) }
        }
        Ok(None) => {
            let selected = state.cast::<Value<Tag, Cold>>();
            unsafe {
                ptr::addr_of_mut!((*selected).value).write(header);
                ptr::addr_of_mut!((*selected).tag).write(unrouted);
            }
            ControlFlow::Break(unsafe { turn.pause_head(state, input, native, life, id) })
        }
        Ok(Some(_)) => unsafe {
            finish_cold::<ID, W, L, D>(header, input, state, turn, life, id, native)
        },
    }
}

unsafe fn finish_cold<'out, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
    header: Cold,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut D::Request,
    turn: &mut Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: Dispatch<'d, ID, W, L>,
{
    let result = header.finish();
    let exchange = life.open(&mut turn.writer.output.session, id);
    let reason = match result {
        Err(error) => Rejection::cold(error),
        Ok(()) => Rejection::Close(canned::NOT_FOUND),
    };
    ControlFlow::Break(unsafe { turn.reject(state, input, life, id, exchange, (), reason, native) })
}

unsafe fn reject_cold<'out, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
    state: *mut D::Request,
    turn: &mut Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    error: head::Error<Infallible, Infallible>,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: Dispatch<'d, ID, W, L>,
{
    let exchange = life.open(&mut turn.writer.output.session, id);
    let reason = Rejection::cold(error);
    ControlFlow::Break(unsafe { turn.reject(state, input, life, id, exchange, (), reason, native) })
}

/// Static route selection and access to its existing application fields.
pub trait Head<'env, 'd, ID, W, L, const OP: usize>: Dispatch<'d, ID, W, L> + Sized
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    type Route;
    type Wire;
    type Tag: Copy;
    type Schema: route::Schema;
    type Line;
    type Storage: wire::raw::Storage<Self::Schema, Self::Line>;
    type Admission: head::Admission + Copy;
    type State;
    type Guard: guard::Guard<Self::State>;
    type Method: Copy;
    type Id;
    type IdError: Into<Rejection<'d>>;
    type Protocol;
    type Date<'stamp>;
    type Input<S: buffer::raw::Source>;
    const METHOD: Self::Method;
    const RESPONSE: Method;
    const WANT_DATE: bool;

    fn next(self: Pin<&Self>) -> Result<Self::Id, Self::IdError>;
    fn wire(input: *const [u8]) -> Self::Wire;
    fn date<'stamp>(value: Option<&'stamp [u8; 29]>) -> Self::Date<'stamp>;

    fn admitted<S: buffer::raw::Source, H: Borrow<Self::Input<S>>>(
        permit: Self::Admission,
        head: &H,
        framing: &framing::Admission,
        canon: &Fields,
    ) -> Result<Self::Protocol, <Self::Admission as head::Admission>::Error>;

    /// # Safety
    /// State is this selected route's original allocation and owns its live fields.
    unsafe fn execute<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        const FRESH: bool,
        O,
        S: buffer::raw::Source,
        H,
    >(
        self: Pin<&mut Self>,
        origin: O,
        end: field::End,
        fields: <Self::Schema as request::Fields>::RawHeaders,
        params: <Self::Schema as route::Schema>::RawParams,
        framing: framing::Admission,
        layout: request::Layout,
        response: Context,
        protocol: Self::Protocol,
        req_id: Self::Id,
        date: Self::Date<'_>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        start: usize,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        O: ReadHead<
                'input,
                'cursor,
                'fresh,
                FRESH,
                Self::Schema,
                Self::Storage,
                Self::Line,
                Wire = S,
                Head = H,
            >,
        H: Borrow<Self::Input<S>>;

    /// # Safety
    /// State owns the selected layouts. Input and Turn retain their original loans until the
    /// terminal consumes the completed head and value; no parent destructor remains active.
    unsafe fn run<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        'turn,
        const FRESH: bool,
        const EMPTY: bool,
        const POLLED: bool,
        const REPEAT: bool,
        const Q: usize,
        const FAMILY: usize,
        const CONNECT: bool,
        Zip,
        P,
        O,
    >(
        origin: O,
        end: field::End,
        mut fields: <Self::Schema as request::Fields>::RawHeaders,
        params: <Self::Schema as route::Schema>::RawParams,
        framing: framing::Admission,
        layout: request::Layout,
        response: Context,
        date: Self::Date<'_>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        start: usize,
        state: *mut Self::Request,
        turn: &mut Turn<'turn, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        gzip: Zip,
        reserve: P,
        quota: [&mut u32; Q],
        maximum: usize,
        limits: &chunk::Limit,
        empty: Self::Tag,
        tag_fix: Self::Tag,
        tag_dyn: Self::Tag,
        mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        Self::Schema: route::Schema<Head = Self::Storage>,
        <Self::Schema as route::Schema>::Body: flow::raw::Buffer<'d>,
        P: Reserve<'d, Q>,
        O: ReadHead<'input, 'cursor, 'fresh, FRESH, Self::Schema, Self::Storage, Self::Line>,
        O::Head: Borrow<QueryInput<Self::Schema, O::Wire>>,
        Self: Execute<
                'env,
                'd,
                POLLED,
                REPEAT,
                Q,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                <<<Self as Head<'env, 'd, ID, W, L, OP>>::Schema as route::Schema>::Body as flow::raw::Codec<'d>>::Output<(), ()>,
                Zip,
                P::Permit,
            >,
        for<'frame> Self: Execute<
                'env,
                'd,
                POLLED,
                REPEAT,
                Q,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                <<<Self as Head<'env, 'd, ID, W, L, OP>>::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'frame>,
                Zip,
                P::Permit,
            >,
        for<'frame, 'ranges> Self: Execute<
                'env,
                'd,
                POLLED,
                REPEAT,
                Q,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                <<<Self as Head<'env, 'd, ID, W, L, OP>>::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::Ranged<
                    'frame,
                    'ranges,
                    u32,
                >,
                Zip,
                P::Permit,
            >,
{
        let turn_ptr = ptr::from_mut(turn);
        let turn = unsafe { &mut *turn_ptr };
        let denied = 'head: {
            let mut proof = life.body(exchange);
            if CONNECT && response.connection() == Connection::Close {
                break 'head Rejection::Failed(wire::Failure::BadRequest);
            }
            let frame_in = match admit_body::<EMPTY>(framing.body(), maximum) {
                Ok(body) => body,
                Err(error) => break 'head Rejection::Failed(error),
            };
            credit::Mutation::Head.record(&mut proof);
            if <<Self::Schema as route::Schema>::Query as query::Fields<
                Self::Schema,
            >>::parse_input::<O::Wire>(&mut fields, Borrow::borrow(origin.head()))
            .is_err()
            {
                break 'head Rejection::Close(canned::BAD_REQUEST);
            }
            let mut scan = Default::default();
            let (consumed, received) = if EMPTY {
                drop(proof);
                (start, Payload::Empty)
            } else {
                let progress = unsafe {
                    turn.receive.buffered::<
                        FRESH,
                        POLLED,
                        false,
                        Self::Tag,
                        Self::Request,
                        Self::Schema,
                        BufferedInput<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>, usize, ()>,
                        Self::Line,
                        O,
                        _,
                        _,
                    >(
                        &mut *state,
                        &origin,
                        end.wire_len(),
                        layout,
                        params,
                        fields,
                        response,
                        exchange,
                        (),
                        start,
                        frame_in,
                        maximum,
                        limits,
                        &mut scan,
                        empty,
                        tag_fix,
                        tag_dyn,
                        (),
                        (),
                        proof,
                    )
                };
                match progress {
                    Ok(Some(complete)) => complete,
                    pending @ Ok(None) => {
                        drop(pending);
                        let (input, source) = origin.into_parts();
                        input.consume_max(usize::MAX);
                        drop(source);
                        turn.writer.capture = Default::default();
                        return ControlFlow::Break(if framing.expectation().is_continue() {
                            native.get_mut().truncate(turn.writer.checkpoint);
                            turn.interim(input, native, life, id)
                        } else {
                            unsafe { turn.idle(state, input, native, life, id) }
                        });
                    }
                    Err(error) => break 'head error,
                }
            };
            let (input, source) = origin.into_parts();
            let cursor = ptr::from_mut(&mut *input);
            let view = unsafe { &*cursor }.view();
            let len = received.len();
            let discard = if POLLED {
                0
            } else {
                match (
                    <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::INTAKE,
                    received.length(),
                ) {
                    (body::Intake::Discard, admit::Length::Known(len)) => len,
                    _ => 0,
                }
            };
            let mut source = ManuallyDrop::new('completed: {
                let rejected;
                {
                    let done = unsafe {
                        O::complete(source, view, end.wire_len(), layout, params, fields)
                    };
                    match done {
                        Ok(source) => break 'completed source,
                        Err(error) => rejected = error,
                    }
                }
                let (owner, error) = rejected.into_parts();
                drop(received);
                return ControlFlow::Break(unsafe {
                    turn.reject(
                        state,
                        input,
                        life,
                        id,
                        exchange,
                        owner,
                        Rejection::Failed(error),
                        native,
                    )
                });
            });
            let source: slot::Occupied<'_, O::Complete<'_>> = unsafe {
                slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *source).cast()).assume_init()
            };
            let denied = 'value: {
                let received = received;
                if EMPTY {
                    let origin = match <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<
                        'd,
                    >>::INTAKE
                        .retention()
                    {
                        admit::Retention::Retained => match view.try_get(start..start) {
                            Ok(value) => value.as_slice(),
                            Err(error) => {
                                break 'value Rejection::Failed(wire::Failure::Input(
                                    InputError::Range(error),
                                ));
                            }
                        },
                        admit::Retention::Discarded => &[],
                    };
                    drop(received);
                    let target = match reserve.reserve(&quota) {
                        Ok(permit) => permit,
                        Err(reason) => {
                            drop(source);
                            return ControlFlow::Break(unsafe {
                                turn.reject(
                                    state,
                                    input,
                                    life,
                                    id,
                                    exchange,
                                    (),
                                    reason.into(),
                                    native,
                                )
                            });
                        }
                    };
                    let mut value = ManuallyDrop::new(
                        <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::empty_at(
                            origin,
                        ),
                    );
                    let value: slot::Occupied<
                        '_,
                        <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                    > = unsafe {
                        slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *value).cast())
                            .assume_init()
                    };
                    return unsafe {
                        <Self as Execute<
                            'env,
                            'd,
                            POLLED,
                            REPEAT,
                            Q,
                            FAMILY,
                            CONNECT,
                            OP,
                            ID,
                            W,
                            L,
                            <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<
                                '_,
                            >,
                            Zip,
                            P::Permit,
                        >>::execute::<true, FRESH, O::Backing<'_>, _, _>(
                            native,
                            source,
                            value,
                            cursor,
                            Self::wire(if FRESH && REPEAT {
                                view.as_slice()
                            } else {
                                &[]
                            }),
                            state,
                            turn_ptr,
                            life,
                            id,
                            exchange,
                            response,
                            app,
                            date,
                            gzip,
                            quota,
                            target,
                            consumed,
                            discard,
                        )
                    };
                }
                let borrowed: &[u8] = 'payload: {
                    let chunks;
                    let pages;
                    'streamed: {
                        'chunked: {
                            let payload =
                                (
                                    <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<
                                        'd,
                                    >>::INTAKE
                                        .retention(),
                                    received,
                                );
                            match payload {
                                (
                                    admit::Retention::Discarded,
                                    payload @ (Payload::Empty | Payload::Inline(_)),
                                ) => {
                                    drop(payload);
                                    break 'payload &[];
                                }
                                (admit::Retention::Discarded, payload)
                                | (_, payload @ Payload::Discarded(_)) => {
                                    drop(payload);
                                    if let Err(error) = admit::Plan::new(
                                        <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::INTAKE.retention(),
                                        maximum,
                                        admit::Length::Unknown,
                                    )
                                    .try_admit(maximum, len)
                                    {
                                        break 'value Rejection::Failed(wire::Failure::Admission(error));
                                    }
                                    break 'payload &[];
                                }
                                (_, payload @ (Payload::Empty | Payload::Inline(_))) => {
                                    drop(payload);
                                    let bytes = match view.try_get(start..consumed) {
                                        Ok(value) => value.as_slice(),
                                        Err(error) => {
                                            break 'value Rejection::Failed(wire::Failure::Input(
                                                InputError::Range(error),
                                            ));
                                        }
                                    };
                                    break 'payload bytes;
                                }
                                (_, Payload::Chunked(value)) => {
                                    chunks = value;
                                    break 'chunked;
                                }
                                (_, Payload::Streamed(value)) => {
                                    pages = value;
                                    break 'streamed;
                                }
                            }
                        }
                        let spans = unsafe {
                            hold::raw::Set::from_parts(view.as_slice(), chunks.into_ranges(), len)
                        };
                        if let Err(error) =
                            admit::Plan::new(
                                <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<
                                    'd,
                                >>::INTAKE
                                    .retention(),
                                maximum,
                                admit::Length::Unknown,
                            )
                            .try_admit(maximum, len)
                        {
                            break 'value Rejection::Failed(wire::Failure::Admission(error));
                        }
                        let target = match reserve.reserve(&quota) {
                            Ok(permit) => permit,
                            Err(reason) => {
                                drop(source);
                                return ControlFlow::Break(unsafe {
                                    turn.reject(
                                        state,
                                        input,
                                        life,
                                        id,
                                        exchange,
                                        (),
                                        reason.into(),
                                        native,
                                    )
                                });
                            }
                        };
                        let decoded = 'normalized: {
                            let error;
                            {
                                let decoded =
                                    <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<
                                        'd,
                                    >>::ranges(spans, scan, len);
                                match decoded {
                                    Ok(value) => break 'normalized value,
                                    Err(cause) => error = cause,
                                }
                            }
                            let source = <O::Complete<'_> as Origin<
                                Self::Schema,
                                Self::Storage,
                                O::Backing<'_>,
                            >>::release(source);
                            if POLLED {
                                drop(source);
                                life.reject(exchange);
                                life.diagnostic(&error);
                                turn.writer.output.reason =
                                    Some(wire::Failure::Route(Reject::Unavailable).body());
                            } else {
                                life.reject(exchange);
                                life.diagnostic(&error);
                                turn.writer.output.reason =
                                    Some(wire::Failure::Route(Reject::Unavailable).body());
                                drop(source);
                            }
                            native.get_mut().truncate(turn.writer.checkpoint);
                            turn.writer.capture = Default::default();
                            drop(target);
                            return ControlFlow::Break(unsafe {
                                turn.idle(state, input, native, life, id)
                            });
                        };
                        match decoded {
                            ControlFlow::Continue(value) => {
                                let mut value = ManuallyDrop::new(value);
                                let value: slot::Occupied<
                                    '_,
                                    <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<
                                        'd,
                                    >>::Ranged<'_, '_, u32>,
                                > = unsafe {
                                    slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *value).cast())
                                        .assume_init()
                                };
                                return unsafe {
                                    <Self as Execute<
                            'env,
                            'd,
                            POLLED,
                            REPEAT,
                            Q,
                            FAMILY,
                            CONNECT,
                            OP,
                            ID,
                            W,
                            L,
                            <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::Ranged<'_, '_, u32>,
                            Zip,
                            P::Permit,
                        >>::execute::<true, FRESH, O::Backing<'_>, _, _>(
                                        native,
                                        source,
                                        value,
                                        cursor,
                                        Self::wire(if FRESH && REPEAT {
                                            view.as_slice()
                                        } else {
                                            &[]
                                        }),
                                        state,
                                        turn_ptr,
                                        life,
                                        id,
                                        exchange,
                                        response,
                                        app,
                                        date,
                                        gzip,
                                        quota,
                                        target,
                                        consumed,
                                        discard,
                                    )
                                };
                            }
                            ControlFlow::Break(value) => {
                                let mut value = ManuallyDrop::new(value);
                                let value: slot::Occupied<
                                    '_,
                                    <<Self::Schema as route::Schema>::Body as flow::raw::Codec<
                                        'd,
                                    >>::Output<(), ()>,
                                > = unsafe {
                                    slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *value).cast())
                                        .assume_init()
                                };
                                return unsafe {
                                    <Self as Execute<
                            'env,
                            'd,
                            POLLED,
                            REPEAT,
                            Q,
                            FAMILY,
                            CONNECT,
                            OP,
                            ID,
                            W,
                            L,
                            <<Self::Schema as route::Schema>::Body as flow::raw::Codec<'d>>::Output<(), ()>,
                            Zip,
                            P::Permit,
                        >>::execute::<true, FRESH, O::Backing<'_>, _, _>(
                                        native,
                                        source,
                                        value,
                                        cursor,
                                        Self::wire(if FRESH && REPEAT {
                                            view.as_slice()
                                        } else {
                                            &[]
                                        }),
                                        state,
                                        turn_ptr,
                                        life,
                                        id,
                                        exchange,
                                        response,
                                        app,
                                        date,
                                        gzip,
                                        quota,
                                        target,
                                        consumed,
                                        discard,
                                    )
                                };
                            }
                        }
                    }
                    let track = match admit::Plan::new(
                        <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::INTAKE
                            .retention(),
                        maximum,
                        admit::Length::Unknown,
                    )
                    .try_admit(maximum, len)
                    {
                        Ok(track) => track,
                        Err(error) => {
                            break 'value Rejection::Failed(wire::Failure::Admission(error));
                        }
                    };
                    let target = match reserve.reserve(&quota) {
                        Ok(permit) => permit,
                        Err(reason) => {
                            drop(pages);
                            drop(source);
                            return ControlFlow::Break(unsafe {
                                turn.reject(
                                    state,
                                    input,
                                    life,
                                    id,
                                    exchange,
                                    (),
                                    reason.into(),
                                    native,
                                )
                            });
                        }
                    };
                    let value = match unsafe {
                        <<<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::Ingress as flow::raw::Ingress<
                            'd,
                            <Self::Schema as route::Schema>::Body,
                        >>::complete(pages, scan, track.len())
                    } {
                        Ok(value) => value,
                        Err(rejected) => {
                            let (pages, error) = rejected.into_parts();
                            let source = <O::Complete<'_> as Origin<
                                Self::Schema,
                                Self::Storage,
                                O::Backing<'_>,
                            >>::release(source);
                            drop(pages);
                            if POLLED {
                                drop(source);
                                life.reject(exchange);
                                life.diagnostic(&error);
                                turn.writer.output.reason =
                                    Some(wire::Failure::Route(Reject::Unavailable).body());
                            } else {
                                life.reject(exchange);
                                life.diagnostic(&error);
                                turn.writer.output.reason =
                                    Some(wire::Failure::Route(Reject::Unavailable).body());
                                drop(source);
                            }
                            native.get_mut().truncate(turn.writer.checkpoint);
                            turn.writer.capture = Default::default();
                            drop(target);
                            return ControlFlow::Break(unsafe {
                                turn.idle(state, input, native, life, id)
                            });
                        }
                    };
                    return unsafe {
                        <Self as Execute<
                            'env,
                            'd,
                            POLLED,
                            REPEAT,
                            Q,
                            FAMILY,
                            CONNECT,
                            OP,
                            ID,
                            W,
                            L,
                            <<Self::Schema as route::Schema>::Body as flow::raw::Codec<'d>>::Output<
                                (),
                                (),
                            >,
                            Zip,
                            P::Permit,
                        >>::execute::<true, FRESH, O::Backing<'_>, _, _>(
                            native,
                            source,
                            value,
                            cursor,
                            Self::wire(if FRESH && REPEAT {
                                view.as_slice()
                            } else {
                                &[]
                            }),
                            state,
                            turn_ptr,
                            life,
                            id,
                            exchange,
                            response,
                            app,
                            date,
                            gzip,
                            quota,
                            target,
                            consumed,
                            discard,
                        )
                    };
                };
                let target = match reserve.reserve(&quota) {
                    Ok(permit) => permit,
                    Err(reason) => {
                        drop(source);
                        return ControlFlow::Break(unsafe {
                            turn.reject(state, input, life, id, exchange, (), reason.into(), native)
                        });
                    }
                };
                let mut value = ManuallyDrop::new(
                    <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::fresh(
                        borrowed, scan, len,
                    ),
                );
                let value: slot::Occupied<
                    '_,
                    <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                > = unsafe {
                    slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *value).cast()).assume_init()
                };
                return unsafe {
                    <Self as Execute<
                        'env,
                        'd,
                        POLLED,
                        REPEAT,
                        Q,
                        FAMILY,
                        CONNECT,
                        OP,
                        ID,
                        W,
                        L,
                        <<Self::Schema as route::Schema>::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                        Zip,
                        P::Permit,
                    >>::execute::<true, FRESH, O::Backing<'_>, _, _>(
                        native,
                        source,
                        value,
                        cursor,
                        Self::wire(if FRESH && REPEAT {
                            view.as_slice()
                        } else {
                            &[]
                        }),
                        state,
                        turn_ptr,
                        life,
                        id,
                        exchange,
                        response,
                        app,
                        date,
                        gzip,
                        quota,
                        target,
                        consumed,
                        discard,
                    )
                };
            };
            let source =
                <O::Complete<'_> as Origin<Self::Schema, Self::Storage, O::Backing<'_>>>::release(
                    source,
                );
            return ControlFlow::Break(unsafe {
                turn.reject(state, input, life, id, exchange, source, denied, native)
            });
        };
        let (input, source) = origin.into_parts();
        ControlFlow::Break(unsafe {
            turn.reject(state, input, life, id, exchange, source, denied, native)
        })
    }

    /// # Safety
    /// The selected root owns the route's admitted header and body layouts.
    unsafe fn receive<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        const NEGOTIATE: bool,
    >(
        self: Pin<&mut Self>,
        request: line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>,
        params: <Self::Schema as route::Schema>::RawParams,
        head_tag: Self::Tag,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>: Check<'d, Self::State, Self::Guard, Self::Method>
            + Borrow<Self::Input<&'input mut crate::Cursor<'cursor, 'fresh>>>
            + ReadHead<
                'input,
                'cursor,
                'fresh,
                true,
                Self::Schema,
                Self::Storage,
                Self::Line,
                Wire = &'input mut crate::Cursor<'cursor, 'fresh>,
                Head = line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>,
            >,
        wire::Failure: From<<Self::Admission as head::Admission>::Error>,
    {
        let input = request.owner().view();
        let line = request.request();
        let mut fields = Default::default();
        let mut permit = Self::Admission::default();
        let mut canon = Fields::default();
        let mut flags = Flags::default();
        let end = match unsafe {
            read_fresh_head::<
                NEGOTIATE,
                Self::Tag,
                Self::Request,
                Self::Schema,
                Self::Storage,
                Self::Line,
                Self::Admission,
            >(
                &mut *state,
                head_tag,
                &line,
                input,
                &mut fields,
                &mut permit,
                &mut canon,
                &mut flags,
                params,
            )
        } {
            Ok(Some(end)) => end,
            Ok(None) => {
                return ControlFlow::Break(unsafe {
                    turn.pause_head(state, request.into_source(), native, life, id)
                });
            }
            Err(error) => {
                return unsafe {
                    reject_head(
                        state,
                        turn,
                        request.into_source(),
                        life,
                        id,
                        (),
                        error,
                        native,
                    )
                };
            }
        };
        unsafe {
            finish_head::<true, OP, ID, W, L, Self, _>(
                self, request, end, fields, permit, canon, params, state, turn, life, clock, id,
                app, native,
            )
        }
    }

    /// # Safety
    /// The selected root owns the route's admitted header and body layouts.
    unsafe fn read_stored<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        const NEGOTIATE: bool,
    >(
        self: Pin<&mut Self>,
        request: line::Request<recv::Buffer>,
        input: &'input mut crate::Cursor<'cursor, 'fresh>,
        params: <Self::Schema as route::Schema>::RawParams,
        head_tag: Self::Tag,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        <Self::Storage as wire::raw::Storage<Self::Schema, Self::Line>>::Source:
            Check<'d, Self::State, Self::Guard, Self::Method> + Borrow<Self::Input<recv::Buffer>>,
        (
            <Self::Storage as wire::raw::Storage<Self::Schema, Self::Line>>::Source,
            &'input mut crate::Cursor<'cursor, 'fresh>,
        ): ReadHead<
                'input,
                'cursor,
                'fresh,
                false,
                Self::Schema,
                Self::Storage,
                Self::Line,
                Wire = recv::Buffer,
                Head = <Self::Storage as wire::raw::Storage<Self::Schema, Self::Line>>::Source,
            >,
        wire::Failure: From<<Self::Admission as head::Admission>::Error>,
    {
        let length = request.as_ref().len();
        if length > <Self::Admission as head::Admission>::MAX_BYTES.min(head::MAX_BYTES) {
            drop(request);
            return unsafe {
                reject_head(
                    state,
                    turn,
                    input,
                    life,
                    id,
                    (),
                    head::Error::<
                        <Self::Schema as request::Fields>::Error,
                        <Self::Admission as head::Admission>::Error,
                    >::Length {
                        len: length,
                    },
                    native,
                )
            };
        }
        let line = request.request();
        let cursor = match field::Cursor::after(&line, 128) {
            Ok(cursor) => cursor,
            Err(error) => {
                drop(request);
                return unsafe {
                    reject_head(
                        state,
                        turn,
                        input,
                        life,
                        id,
                        (),
                        head::Error::<
                            <Self::Schema as request::Fields>::Error,
                            <Self::Admission as head::Admission>::Error,
                        >::Syntax(error),
                        native,
                    )
                };
            }
        };
        let mut header = ReceivingHead::<Self::Schema, Self::Storage, Self::Line, Self::Admission> {
            source: request.into(),
            token: Default::default(),
            raw: Default::default(),
            admission: Default::default(),
            canonical: Default::default(),
            flags: Default::default(),
            cursor,
            params,
        };
        let base = header.cursor.next();
        let end = match <Self::Storage as wire::raw::Storage<Self::Schema, Self::Line>>::resume::<
            Self::Admission,
            NEGOTIATE,
        >(&mut header, input.as_ref(), base)
        {
            Err(error) => {
                drop(header);
                return unsafe { reject_head(state, turn, input, life, id, (), error, native) };
            }
            Ok(None) => {
                let selected = state.cast::<Value<
                    Self::Tag,
                    ReceivingHead<Self::Schema, Self::Storage, Self::Line, Self::Admission>,
                >>();
                unsafe {
                    ptr::addr_of_mut!((*selected).value).write(header);
                    ptr::addr_of_mut!((*selected).tag).write(head_tag);
                }
                return ControlFlow::Break(unsafe {
                    turn.pause_head(state, input, native, life, id)
                });
            }
            Ok(Some(end)) => {
                input.consume_max(end.wire_len().get() as usize - base);
                end
            }
        };
        let Header {
            source,
            token,
            raw: fields,
            admission: permit,
            canonical: canon,
            params,
            ..
        } = header;
        drop(token);
        unsafe {
            finish_head::<false, OP, ID, W, L, Self, _>(
                self,
                (source, input),
                end,
                fields,
                permit,
                canon,
                params,
                state,
                turn,
                life,
                clock,
                id,
                app,
                native,
            )
        }
    }

    /// # Safety
    /// The selected root owns the route's admitted header and body layouts.
    unsafe fn resume<'input, 'cursor: 'input, 'fresh: 'input, 'out, 'a, 'w, const NEGOTIATE: bool>(
        self: Pin<&mut Self>,
        input: &'input mut crate::Cursor<'cursor, 'fresh>,
        empty: Self::Tag,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        clock: &date::Clock,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        <Self::Storage as wire::raw::Storage<Self::Schema, Self::Line>>::Source:
            Check<'d, Self::State, Self::Guard, Self::Method> + Borrow<Self::Input<recv::Buffer>>,
        (
            <Self::Storage as wire::raw::Storage<Self::Schema, Self::Line>>::Source,
            &'input mut crate::Cursor<'cursor, 'fresh>,
        ): ReadHead<
                'input,
                'cursor,
                'fresh,
                false,
                Self::Schema,
                Self::Storage,
                Self::Line,
                Wire = recv::Buffer,
                Head = <Self::Storage as wire::raw::Storage<Self::Schema, Self::Line>>::Source,
            >,
        wire::Failure: From<<Self::Admission as head::Admission>::Error>,
    {
        let selected = state.cast::<Value<
            Self::Tag,
            ReceivingHead<Self::Schema, Self::Storage, Self::Line, Self::Admission>,
        >>();
        let header = unsafe { &mut *ptr::addr_of_mut!((*selected).value) };
        let base = header.cursor.next();
        let end = match <Self::Storage as wire::raw::Storage<Self::Schema, Self::Line>>::resume::<
            Self::Admission,
            NEGOTIATE,
        >(header, input.as_ref(), base)
        {
            Err(error) => {
                unsafe {
                    ptr::addr_of_mut!((*selected).tag).write(empty);
                    ptr::drop_in_place(header);
                }
                return unsafe { reject_head(state, turn, input, life, id, (), error, native) };
            }
            Ok(None) => {
                return ControlFlow::Break(unsafe {
                    turn.pause_head(state, input, native, life, id)
                });
            }
            Ok(Some(end)) => {
                input.consume_max(end.wire_len().get() as usize - base);
                end
            }
        };
        unsafe {
            ptr::addr_of_mut!((*selected).tag).write(empty);
        }
        let Header {
            source,
            token,
            raw: fields,
            admission: permit,
            canonical: canon,
            params,
            ..
        } = unsafe { ptr::read(header) };
        drop(token);
        unsafe {
            finish_head::<false, OP, ID, W, L, Self, _>(
                self,
                (source, input),
                end,
                fields,
                permit,
                canon,
                params,
                state,
                turn,
                life,
                clock,
                id,
                app,
                native,
            )
        }
    }

    /// # Safety
    /// Selected is this root's sole initialized input product; terminal loans end before root reuse.
    unsafe fn respond<
        'out,
        'a,
        'w,
        const POLLED: bool,
        const Q: usize,
        const FAMILY: usize,
        const CONNECT: bool,
        B,
        Parser,
        E,
        Zip,
        P,
    >(
        selected: slot::Occupied<
            '_,
            BufferedInput<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>, B, Parser>,
        >,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        gzip: Zip,
        clock: &date::Clock,
        reserve: P,
        quota: [&mut u32; Q],
        empty: Self::Tag,
        mut native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        B: admit::Extent,
        E: From<ingress::Error>,
        wire::Failure: From<E>,
        Self::Schema: route::Schema<Head = Self::Storage>,
        HeadData<Self::Schema, storage::Shared>:
            Origin<Self::Schema, Self::Storage, storage::Shared>,
        P: Reserve<'d, Q>,
        Self: Execute<
                'env,
                'd,
                POLLED,
                false,
                Q,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                <<<Self as Head<'env, 'd, ID, W, L, OP>>::Schema as route::Schema>::Body as flow::raw::Codec<'d>>::Output<(), ()>,
                Zip,
                P::Permit,
            >,
{
        let mut storage = selected.into_uninit();
        let exchange = unsafe { (*storage.get_mut().as_mut_ptr()).exchange };
        let Some(complete) = (unsafe {
            turn.receive
                .resume::<Self::Tag, B, Parser, E, Self::Schema, _, _>(
                    &mut storage,
                    progress,
                    input,
                    &mut turn.writer.output.reason,
                    &mut turn.progress.body,
                    life,
                    exchange,
                    empty,
                )
        }) else {
            drop(storage);
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
        };
        let response = unsafe { (*storage.get_mut().as_mut_ptr()).response };
        let stamp = if Self::WANT_DATE {
            Some(clock.load())
        } else {
            None
        };
        let date = match &stamp {
            Some(stamp) => Some(stamp.as_bytes()),
            None => None,
        };
        let selected = storage.get_mut().as_mut_ptr();
        let Some(body) = (unsafe {
            complete_parts::<Self::Tag, B, Parser, Self::Schema, ID, W, Self::Frame, Self::Mode, L>(
                storage,
                complete.body_len,
                life,
                exchange,
                empty,
                &mut turn.writer.output.reason,
                turn.writer.checkpoint,
                &mut turn.writer.capture,
                &mut native,
            )
        }) else {
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
        };
        let head: slot::Occupied<'_, HeadData<Self::Schema, storage::Shared>> = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request.head).cast())
                .assume_init()
        };
        let target = match reserve.reserve(&quota) {
            Ok(permit) => permit,
            Err(reason) => {
                drop(body);
                drop(head);
                session::reject::<_, _, false>(
                    life,
                    exchange,
                    reason.into(),
                    &mut turn.writer.output.reason,
                );
                native.get_mut().truncate(turn.writer.checkpoint);
                turn.writer.capture = Default::default();
                return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
            }
        };
        let value = match flow::raw::Receiver::complete(body) {
            Ok(value) => value,
            Err(rejected) => {
                let (body, error) = rejected.into_parts();
                if POLLED {
                    drop(body);
                    drop(head);
                    exchange.retire(life, life::Outcome::Rejected);
                    life.diagnostic(&error);
                    turn.writer.output.reason =
                        Some(wire::Failure::Route(Reject::Unavailable).body());
                } else {
                    exchange.retire(life, life::Outcome::Rejected);
                    life.diagnostic(&error);
                    turn.writer.output.reason =
                        Some(wire::Failure::Route(Reject::Unavailable).body());
                    drop(body);
                    drop(head);
                }
                native.get_mut().truncate(turn.writer.checkpoint);
                turn.writer.capture = Default::default();
                drop(target);
                return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
            }
        };
        unsafe {
            <Self as Execute<
                'env,
                'd,
                POLLED,
                false,
                Q,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                <<<Self as Head<'env, 'd, ID, W, L, OP>>::Schema as route::Schema>::Body as flow::raw::Codec<'d>>::Output<(), ()>,
                Zip,
                P::Permit,
            >>::execute::<false, false, storage::Shared, _, _>(
                native,
                head,
                value,
                input,
                Self::wire(&[]),
                state,
                turn,
                life,
                id,
                exchange,
                response,
                app,
                Self::date(date),
                gzip,
                quota,
                target,
                complete.consumed,
                0,
            )
        }
    }

    /// # Safety
    /// The selected root owns the exact input/work layouts and their tags.
    unsafe fn receive_task<
        'pool,
        'brand,
        'store,
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        const FRESH: bool,
        const EMPTY: bool,
        const BUILD: bool,
        const Q: usize,
        const N: usize,
        B,
        O,
        F,
        Case,
        Maker,
        Timer,
    >(
        origin: O,
        end: field::End,
        mut fields: <Self::Schema as request::Fields>::RawHeaders,
        params: <Self::Schema as route::Schema>::RawParams,
        framing: framing::Admission,
        layout: request::Layout,
        response: Context,
        req_id: request::Id<'d>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        start: usize,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        pool: &'pool mut StreamPool<'brand, 'store, 'd, Self::Task, ID, N>,
        case: Case,
        quota: [&mut u32; Q],
        maker: &Maker,
        timer: &Timer,
        maximum: usize,
        limits: &chunk::Limit,
        empty: Self::Tag,
        tag_fix: Self::Tag,
        tag_dyn: Self::Tag,
        work_fix: B::Work<Self::Tag>,
        work_dyn: B::Work<Self::Tag>,
        done_tag: Self::Tag,
        mut native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        Self::Activity: self::Activity<Id<'brand, 'd, ID>>,
        Self::State: 'env,
        Self::Schema: route::Own<'d> + route::Schema<Head = Self::Storage>,
        B: Buffering<
                'd,
                Self::Schema,
                Codec = <Self::Schema as route::Own<'d>>::Codec,
                Id = request::Id<'d>,
            >,
        O: ReadHead<'input, 'cursor, 'fresh, FRESH, Self::Schema, Self::Storage, Self::Line>,
        O::Head: Borrow<QueryInput<Self::Schema, O::Wire>>,
        Case: Install<'d, F, Self::Task>,
        Maker: Copy
            + FnOnce(
                (
                    <Self::Schema as route::Own<'d>>::Ready,
                    &'env Self::State,
                    Timer,
                ),
            ) -> F,
        Timer: Copy,
    {
        let denied = 'body: {
            let mut proof = life.body(exchange);
            let frame_in = match admit_body::<EMPTY>(framing.body(), maximum) {
                Ok(body) => body,
                Err(error) => break 'body Rejection::Failed(error),
            };
            credit::Mutation::Head.record(&mut proof);
            if <<Self::Schema as route::Schema>::Query as query::Fields<Self::Schema>>::parse_input::<O::Wire>(
                &mut fields,
                Borrow::borrow(origin.head()),
            )
            .is_err()
            {
                break 'body Rejection::Close(canned::BAD_REQUEST);
            }
            let mut scan = Default::default();
            let (used, received) = if EMPTY {
                (start, Payload::Empty)
            } else {
                match unsafe {
                    turn.receive.buffered::<
                        FRESH,
                        true,
                        BUILD,
                        Self::Tag,
                        Self::Request,
                        Self::Schema,
                        B,
                        Self::Line,
                        O,
                        _,
                        _,
                    >(
                        &mut *state,
                        &origin,
                        end.wire_len(),
                        layout,
                        params,
                        fields,
                        response,
                        exchange,
                        req_id,
                        start,
                        frame_in,
                        maximum,
                        limits,
                        &mut scan,
                        empty,
                        tag_fix,
                        tag_dyn,
                        work_fix,
                        work_dyn,
                        &mut proof,
                    )
                } {
                    Err(error) => break 'body error,
                    Ok(Some(complete)) => complete,
                    Ok(None) => {
                        drop(proof);
                        let (input, source) = origin.into_parts();
                        input.consume_max(usize::MAX);
                        drop(source);
                        turn.writer.capture = Default::default();
                        return ControlFlow::Break(if framing.expectation().is_continue() {
                            native.get_mut().truncate(turn.writer.checkpoint);
                            turn.interim(input, native, life, id)
                        } else {
                            unsafe { turn.idle(state, input, native, life, id) }
                        });
                    }
                }
            };
            drop(proof);
            life.observe(life::Event::InputFinished(exchange));
            let outcome = match &received {
                Payload::Inline(bound) => unsafe {
                    buffer_task::<FRESH, Self::Tag, Self::Request, Self::Schema, Self::Line, O, _, _>(
                        state,
                        response,
                        exchange,
                        empty,
                        done_tag,
                        &origin,
                        end.wire_len(),
                        layout,
                        params,
                        fields,
                        req_id,
                        start,
                        used,
                        admit::Track::fixed(
                            bound,
                            <<<Self::Schema as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::INTAKE
                                .retention(),
                        ),
                        received,
                        scan,
                    )
                },
                _ => {
                    let track = match admit::Plan::new(
                        <<<Self::Schema as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::INTAKE
                            .retention(),
                        maximum,
                        received.length(),
                    )
                    .try_admit(maximum, received.len())
                    {
                        Ok(track) => track,
                        Err(error) => {
                            drop(received);
                            break 'body Rejection::Failed(wire::Failure::Admission(error));
                        }
                    };
                    unsafe {
                        buffer_task::<
                            FRESH,
                            Self::Tag,
                            Self::Request,
                            Self::Schema,
                            Self::Line,
                            O,
                            _,
                            _,
                        >(
                            state,
                            response,
                            exchange,
                            empty,
                            done_tag,
                            &origin,
                            end.wire_len(),
                            layout,
                            params,
                            fields,
                            req_id,
                            start,
                            used,
                            track,
                            received,
                            scan,
                        )
                    }
                }
            };
            match outcome {
                Err(error) => break 'body error,
                Ok(Poll::Pending) => {
                    let (input, source) = origin.into_parts();
                    input.consume_max(used);
                    drop(source);
                    turn.receive.ranges.clear();
                    turn.writer.capture = Default::default();
                    return ControlFlow::Break(unsafe {
                        turn.idle(state, input, native, life, id)
                    });
                }
                Ok(Poll::Ready(request)) => {
                    let (input, source) = origin.into_parts();
                    return unsafe {
                        install_task::<OP, true, Q, N, Self, ID, W, L, _, Timer, Maker, F, Case>(
                            state, turn, input, life, pool, case, quota, source, exchange, req_id,
                            response, used, request, maker, app, timer, native,
                        )
                    };
                }
            }
        };
        let (input, source) = origin.into_parts();
        ControlFlow::Break(unsafe {
            turn.reject(state, input, life, id, exchange, source, denied, native)
        })
    }

    /// # Safety
    /// State owns this route's current fields; the origin remains its original input.
    unsafe fn upgrade<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        const FRESH: bool,
        const FAMILY: usize,
        O,
    >(
        origin: O,
        end: field::End,
        mut fields: <DuplexRequest<'env, Self::Route, Self::State> as request::Fields>::RawHeaders,
        params: <DuplexRequest<'env, Self::Route, Self::State> as route::Schema>::RawParams,
        layout: request::Layout,
        response: Context,
        protocol: ([u8; 28], Option<Span>, Option<Span>),
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        start: usize,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        app: &'env Self::State,
        mut native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w + 'env,
        L::TransportTag: 'd,
        Self::Route: duplex::Route<'env, Self::State>,
        <Self::Route as duplex::Route<'env, Self::State>>::Session: duplex::Session<'d> + server::Upgrade,
        for<'value, 'frame> DuplexRequest<'env, Self::Route, Self::State>: route::Project<
                'd,
                &'value mut <DuplexCodec<'env, Self::Route, Self::State> as flow::raw::Buffer<'d>>::Ready<'frame>,
            >,
        DuplexHead<'env, Self::Route, Self::State>: Read<DuplexRequest<'env, Self::Route, Self::State>>,
        O: ReadHead<
                'input,
                'cursor,
                'fresh,
                FRESH,
                DuplexRequest<'env, Self::Route, Self::State>,
                Wire,
                line::Request<recv::Buffer>,
            >,
        O::Head: Borrow<line::Request<O::Wire>>,
        Self: duplex::Construct<<Self::Route as duplex::Route<'env, Self::State>>::Session, FAMILY>,
        <Self as duplex::Construct<<Self::Route as duplex::Route<'env, Self::State>>::Session, FAMILY>>::Output: duplex::Session<'d>,
        Self::Switch: switch::Engine<
                'd,
                Raw = machine::Machine<'d, <Self as duplex::Construct<<Self::Route as duplex::Route<'env, Self::State>>::Session, FAMILY>>::Output>,
            >,
{
        let consumed = start;
        let input = origin.input();
        let request = Borrow::<line::Request<O::Wire>>::borrow(origin.head());
        let line = request.request();
        let denied = 'opening: {
            let mut proof = life.body(exchange);
            credit::Mutation::Head.record(&mut proof);
            if <<DuplexRequest<'env, Self::Route, Self::State> as route::Schema>::Query as query::Fields<
                DuplexRequest<'env, Self::Route, Self::State>,
            >>::parse_line::<O::Wire, _>(&mut fields, Borrow::borrow(origin.head()))
            .is_err()
            {
                break 'opening Rejection::Close(canned::BAD_REQUEST);
            }
            drop(proof);
            let parsed = match unsafe { origin.borrowed(end.wire_len(), layout, params, fields) } {
                Ok(parsed) => parsed,
                Err(error) => break 'opening Rejection::Failed(error),
            };
            let empty_at = match <<DuplexRequest<'env, Self::Route, Self::State> as route::Schema>::Body as flow::raw::Buffer<'d>>::INTAKE.retention() {
                admit::Retention::Retained => match input.try_get(consumed..consumed) {
                    Ok(bytes) => bytes.as_slice(),
                    Err(error) => {
                        break 'opening Rejection::Failed(wire::Failure::Input(
                            InputError::Range(error),
                        ));
                    }
                },
                admit::Retention::Discarded => &[],
            };
            let parsed =
                <<DuplexRequest<'env, Self::Route, Self::State> as route::Schema>::Head as Read<
                    DuplexRequest<'env, Self::Route, Self::State>,
                >>::project(parsed);
            let raw = 'open: {
                let error = {
                    let mut ready =
                        <DuplexCodec<'env, Self::Route, Self::State> as flow::raw::Buffer<'d>>::empty_at(empty_at);
                    let opened = open_duplex_value::<Self::Route, Self::State, &[u8], _>(
                        &parsed, &mut ready, app,
                    );
                    drop(ready);
                    match opened {
                        Ok(raw) => break 'open raw,
                        Err(error) => error,
                    }
                };
                drop(parsed);
                let (input, source) = origin.into_parts();
                drop(source);
                return ControlFlow::Break(unsafe {
                    turn.reject(
                        state,
                        input,
                        life,
                        id,
                        exchange,
                        (),
                        Rejection::Failed(error),
                        native,
                    )
                });
            };
            let opened = 'upgrade: {
                use server::app::Sink;
                let (accept, origin, cookie) = protocol;
                let handler = server::Upgrade::handler(&raw);
                if let Err(error) =
                    server::Response::upgrade_into(native.get_mut().header(), &accept)
                {
                    handler.failed(server::Error::Capacity(error));
                    break 'upgrade Err(Rejection::Failed(wire::Failure::Output(
                        response::Error::ValueCapacity(error).into(),
                    )));
                }
                let (Some(auth), Ok(target)) = (
                    layout.authority_in(request.as_ref()),
                    str::from_utf8(line.target()),
                ) else {
                    break 'upgrade Err(Rejection::Failed(wire::Failure::BadRequest));
                };
                let Ok(auth) = str::from_utf8(auth) else {
                    break 'upgrade Err(Rejection::Failed(wire::Failure::BadRequest));
                };
                let origin = match origin {
                    None => None,
                    Some(span) => {
                        // SAFETY: admission recorded this span in the unchanged full head.
                        Some(unsafe {
                            slice::from_raw_parts(
                                request.as_ref().as_ptr().add(span.start()),
                                span.len(),
                            )
                        })
                    }
                };
                let cookie = match cookie {
                    None => None,
                    Some(span) => {
                        // SAFETY: admission recorded this span in the unchanged full head.
                        Some(unsafe {
                            slice::from_raw_parts(
                                request.as_ref().as_ptr().add(span.start()),
                                span.len(),
                            )
                        })
                    }
                };
                if let Err(error) = handler.opening(server::Opening {
                    authority: auth,
                    target,
                    origin,
                    cookie,
                }) {
                    handler.failed(error);
                    break 'upgrade Err(Rejection::Close(fixed::Body::new(
                        server::Response::FORBIDDEN,
                    )));
                }
                Ok(())
            };
            if let Err(error) = opened {
                drop(raw);
                drop(parsed);
                let (input, source) = origin.into_parts();
                drop(source);
                return ControlFlow::Break(unsafe {
                    turn.reject(state, input, life, id, exchange, (), error, native)
                });
            }
            let raw = machine::Machine::new(<Self as duplex::Construct<
                <Self::Route as duplex::Route<'env, Self::State>>::Session,
                FAMILY,
            >>::construct(raw));
            drop(parsed);
            let (input, source) = origin.into_parts();
            return ControlFlow::Break(unsafe {
                finish_duplex::<
                    true,
                    true,
                    Self::Request,
                    Self::Activity,
                    Self::Switch,
                    ID,
                    W,
                    Self::Frame,
                    Self::Mode,
                    L,
                    _,
                >(
                    state, turn, input, life, id, exchange, response, consumed, source, raw, native,
                )
            });
        };
        let (input, source) = origin.into_parts();
        ControlFlow::Break(unsafe {
            turn.reject(state, input, life, id, exchange, source, denied, native)
        })
    }

    unsafe fn finish_task<
        'pool,
        'brand,
        'store,
        'out,
        'a,
        'w,
        const BUFFERED: bool,
        const Q: usize,
        const N: usize,
        Timer,
        Maker,
        F,
        Case,
    >(
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        pool: &'pool mut StreamPool<'brand, 'store, 'd, Self::Task, ID, N>,
        case: Case,
        quota: [&mut u32; Q],
        maker: &Maker,
        app: &'env Self::State,
        timer: &Timer,
        empty: Self::Tag,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        L::TransportTag: 'd,
        Self::Schema: route::Own<'d>,
        Self::Activity: self::Activity<Id<'brand, 'd, ID>>,
        Maker: Copy
            + FnOnce(
                (
                    <Self::Schema as route::Own<'d>>::Ready,
                    &'env Self::State,
                    Timer,
                ),
            ) -> F,
        Timer: Copy,
        Case: Install<'d, F, Self::Task>,
    {
        let (exchange, id, response) = if BUFFERED {
            let selected =
                state.cast::<TaskBuffered<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>>>();
            unsafe {
                (
                    (*selected).exchange,
                    (*selected).request.prefix,
                    (*selected).response,
                )
            }
        } else {
            let selected =
                state.cast::<TaskFinished<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>>>();
            unsafe {
                (
                    (*selected).exchange,
                    (*selected).request.prefix,
                    (*selected).response,
                )
            }
        };
        let outcome = if BUFFERED {
            unsafe {
                poll_buffered::<Self::Tag, Self::Schema, conn::Id<'d, ID>>(state.cast(), empty)
            }
            .map_err(|error| wire::Failure::Route(error).body())
        } else {
            let selected =
                state.cast::<TaskFinished<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>>>();
            let Input {
                tag,
                request,
                account,
                ..
            } = unsafe { &mut *selected };
            account.scope(|mut ledger| {
                let mut event = life.body(exchange);
                let mut loan = unsafe { ledger.bind_mut(request).into_slot() };
                let part = match flow::raw::Codec::step_closed(
                    incoming::raw::Buffered::body(loan.reborrow()),
                    &mut ledger,
                    &mut event,
                    body::DEFAULT_BUILD_STEP_BUDGET,
                ) {
                    Poll::Pending => {
                        drop(loan.into_uninit());
                        return Ok(Poll::Pending);
                    }
                    Poll::Ready(Ok(part)) => part,
                    Poll::Ready(Err(error)) => {
                        let reason =
                            wire::Failure::Route(<<Self::Schema as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::reject(&error))
                                .body();
                        *tag = empty;
                        let pointer = loan.as_mut_ptr().as_ptr();
                        let fields = unsafe { ptr::addr_of_mut!((*pointer).head) };
                        let body = unsafe {
                            loan.project(NonNull::new_unchecked(ptr::addr_of_mut!((*pointer).body)))
                        };
                        return Err(unsafe {
                            abandon_task(fields, body, &mut ledger, event, reason)
                        });
                    }
                };
                *tag = empty;
                let request = incoming::raw::Buffered::request::<Self::Schema, _, _>(
                    loan,
                    part,
                    &mut ledger,
                    &mut event,
                );
                drop(event);
                Ok(Poll::Ready(request))
            })
        };
        match outcome {
            Err(reason) => {
                exchange.retire(life, life::Outcome::Rejected);
                turn.writer.capture = Default::default();
                turn.writer.output.reason = Some(reason);
                ControlFlow::Break(unsafe {
                    turn.idle(state, input, native, life, exchange.connection())
                })
            }
            Ok(Poll::Pending) => ControlFlow::Break(unsafe {
                turn.idle(state, input, native, life, exchange.connection())
            }),
            Ok(Poll::Ready(request)) => unsafe {
                install_task::<OP, false, Q, N, Self, ID, W, L, _, Timer, Maker, F, Case>(
                    state,
                    turn,
                    input,
                    life,
                    pool,
                    case,
                    quota,
                    (),
                    exchange,
                    id,
                    response,
                    0,
                    request,
                    maker,
                    app,
                    timer,
                    native,
                )
            },
        }
    }

    /// # Safety
    /// State owns this Input and Finished destination with the same body address.
    unsafe fn resume_task<
        'pool,
        'brand,
        'store,
        'out,
        'a,
        'w,
        const BUILD: bool,
        const Q: usize,
        const N: usize,
        B: admit::Extent,
        Frame,
        E,
        Timer,
        Maker,
        F,
        Case,
    >(
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        pool: &'pool mut StreamPool<'brand, 'store, 'd, Self::Task, ID, N>,
        case: Case,
        quota: [&mut u32; Q],
        maker: &Maker,
        app: &'env Self::State,
        timer: &Timer,
        empty: Self::Tag,
        work_tag: Self::Tag,
        done_tag: Self::Tag,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        E: From<ingress::Error>,
        wire::Failure: From<E>,
        L::TransportTag: 'd,
        Self::Schema: route::Own<'d>,
        Self::Activity: self::Activity<Id<'brand, 'd, ID>>,
        Maker: Copy
            + FnOnce(
                (
                    <Self::Schema as route::Own<'d>>::Ready,
                    &'env Self::State,
                    Timer,
                ),
            ) -> F,
        Timer: Copy,
        Case: Install<'d, F, Self::Task>,
    {
        use dope::core::BranchError::{First, Second};
        let target = unsafe {
            ptr::addr_of_mut!(
                (*state.cast::<TaskFinished<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>>>())
                    .request
            )
        };
        let selected =
            state.cast::<TaskInput<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>, B, Frame>>();
        let (exchange, id, response) = unsafe {
            (
                (*selected).exchange,
                (*selected).request.prefix,
                (*selected).response,
            )
        };
        let account = unsafe { &mut *ptr::addr_of_mut!((*selected).account) };
        let outcome = account.scope(|mut ledger| {
            let tag = unsafe { &mut *ptr::addr_of_mut!((*selected).tag) };
            let fields = unsafe { ptr::addr_of_mut!((*selected).request.head) };
            let body = unsafe { &mut *ptr::addr_of_mut!((*selected).request.body) };
            let ingress = unsafe { &mut *ptr::addr_of_mut!((*selected).ingress) };
            let mut event;
            let error = 'wire: {
                let complete = match progress {
                    Ok(complete) => complete,
                    Err(error) => {
                        event = life.body(exchange);
                        break 'wire wire::Failure::from(error);
                    }
                };
                if complete.is_none() {
                    turn.progress.body = deadline::Body::Progress;
                    input.consume_max(usize::MAX);
                }
                event = life.body(exchange);
                let limits = credit::Limits::new(body.bound(), body::DEFAULT_MAX_REQUEST_CHUNKS);
                let mut loan = unsafe { ledger.bind_mut(&mut *body) };
                let pushed = match complete {
                    Some(_) => {
                        // SAFETY: the parser completed this exact ingress/ranges pair.
                        let outcome = match unsafe {
                            <<Self::Schema as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::flush(
                                &mut loan,
                                ingress,
                                &mut turn.receive.ranges,
                                &mut ledger,
                                &mut event,
                                limits,
                                limits,
                            )
                        } {
                            Ok(()) => Ok(()),
                            Err(First(error)) => {
                                break 'wire wire::Failure::from(E::from(error));
                            }
                            Err(Second(error)) => Err(error),
                        };
                        turn.progress.body = deadline::Body::Progress;
                        outcome
                    }
                    None => flow::raw::Ingress::<'d, <<Self::Schema as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::Buffer>::push_to(
                        ingress,
                        &mut loan,
                        &mut ledger,
                        &mut event,
                        limits,
                        limits,
                    )
                    .map_err(flow::PushError::discard),
                };
                'pushed: {
                    let reason = match pushed {
                        Err(flow::PushError::Body(error)) => wire::Failure::task_body(error),
                        Err(flow::PushError::Codec(rejected)) => {
                            let ((), error) = rejected.into_parts();
                            wire::Failure::Route(<<Self::Schema as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::reject_push(&error)).body()
                        }
                        Ok(()) => {
                            if BUILD {
                                let loan = unsafe { ledger.bind_mut(&mut *body) };
                                match flow::raw::Codec::poll_open(
                                    loan,
                                    &mut ledger,
                                    &mut event,
                                    body::DEFAULT_BUILD_STEP_BUDGET,
                                ) {
                                    Poll::Pending => {
                                        if complete.is_none() {
                                            *tag = work_tag;
                                        }
                                        break 'pushed;
                                    }
                                    Poll::Ready(Ok(())) => break 'pushed,
                                    Poll::Ready(Err(error)) => {
                                        wire::Failure::Route(<<Self::Schema as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::reject(&error)).body()
                                    }
                                }
                            } else {
                                break 'pushed;
                            }
                        }
                    };
                    *tag = empty;
                    let loan = unsafe { ledger.bind_mut(body).into_slot() };
                    let reason = unsafe { abandon_task(fields, loan, &mut ledger, event, reason) };
                    life.reject(exchange);
                    unsafe {
                        ptr::drop_in_place(ingress);
                    }
                    turn.receive.ranges.clear();
                    return Err(reason);
                }
                drop(event);
                let Some(complete) = complete else {
                    return Ok(Poll::Pending);
                };
                life.observe(life::Event::InputFinished(exchange));
                let mut event = life.body(exchange);
                *tag = empty;
                unsafe {
                    ptr::drop_in_place(ingress);
                }

                // SAFETY: the whole state supplies this field; no narrow owner crosses the transition.
                let pointer = unsafe { ptr::addr_of_mut!((*selected).request.body) };
                if let Err(error) = unsafe { flow::raw::Receiver::close_exact(pointer, complete.body_len) } {
                    let loan = unsafe { ledger.bind_mut(&mut *pointer).into_slot() };
                    let reason = wire::Failure::task_body(error);
                    let reason = unsafe { abandon_task(fields, loan, &mut ledger, event, reason) };
                    exchange.retire(life, life::Outcome::Rejected);
                    turn.writer.capture = Default::default();
                    return Err(reason);
                }
                let mut loan = unsafe { ledger.bind_mut(&mut *target).into_slot() };
                let part = match flow::raw::Codec::step_closed(
                    incoming::raw::Buffered::body(loan.reborrow()),
                    &mut ledger,
                    &mut event,
                    body::DEFAULT_BUILD_STEP_BUDGET,
                ) {
                    Poll::Pending => {
                        drop(loan.into_uninit());
                        unsafe {
                            ptr::addr_of_mut!(
                                (*state.cast::<TaskFinished<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>>>()).frame
                            )
                            .write(());
                        }
                        *tag = done_tag;
                        drop(event);
                        input.consume_max(complete.consumed);
                        turn.receive.ranges.clear();
                        turn.writer.capture = Default::default();
                        return Ok(Poll::Pending);
                    }
                    Poll::Ready(Ok(part)) => part,
                    Poll::Ready(Err(error)) => {
                        let reason = wire::Failure::Route(<<Self::Schema as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::reject(&error)).body();
                        let pointer = loan.as_mut_ptr().as_ptr();
                        let body = unsafe {
                            loan.project(NonNull::new_unchecked(ptr::addr_of_mut!((*pointer).body)))
                        };
                        let reason =
                            unsafe { abandon_task(fields, body, &mut ledger, event, reason) };
                        exchange.retire(life, life::Outcome::Rejected);
                        turn.writer.capture = Default::default();
                        return Err(reason);
                    }
                };
                let request = incoming::raw::Buffered::request::<Self::Schema, _, _>(
                    loan,
                    part,
                    &mut ledger,
                    &mut event,
                );
                drop(event);
                return Ok(Poll::Ready((complete.consumed, request)));
            };
            *tag = empty;
            let loan = unsafe { ledger.bind_mut(body).into_slot() };
            let release = loan.release();
            unsafe {
                ptr::drop_in_place(fields);
            }
            release.discard(event);
            exchange.retire(life, life::Outcome::Cancelled);
            unsafe {
                ptr::drop_in_place(ingress);
            }
            turn.receive.ranges.clear();
            life.diagnostic(&error);
            Err(error.body())
        });
        match outcome {
            Err(reason) => {
                turn.writer.output.reason = Some(reason);
                ControlFlow::Break(unsafe {
                    turn.idle(state, input, native, life, exchange.connection())
                })
            }
            Ok(Poll::Pending) => ControlFlow::Break(unsafe {
                turn.idle(state, input, native, life, exchange.connection())
            }),
            Ok(Poll::Ready((consumed, request))) => unsafe {
                install_task::<OP, true, Q, N, Self, ID, W, L, _, Timer, Maker, F, Case>(
                    state,
                    turn,
                    input,
                    life,
                    pool,
                    case,
                    quota,
                    (),
                    exchange,
                    id,
                    response,
                    consumed,
                    request,
                    maker,
                    app,
                    timer,
                    native,
                )
            },
        }
    }

    /// # Safety
    /// State owns this Input and Finished destination with the same body address.
    unsafe fn discard<
        'pool,
        'brand,
        'store,
        'out,
        'a,
        'w,
        const Q: usize,
        const N: usize,
        B: admit::Extent,
        Frame,
        E,
        Timer,
        Maker,
        F,
        Case,
    >(
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        pool: &'pool mut StreamPool<'brand, 'store, 'd, Self::Task, ID, N>,
        case: Case,
        quota: [&mut u32; Q],
        maker: &Maker,
        app: &'env Self::State,
        timer: &Timer,
        empty: Self::Tag,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        wire::Failure: From<E>,
        L::TransportTag: 'd,
        Self::Schema: route::Own<'d, Codec = ()>,
        Self::Activity: self::Activity<Id<'brand, 'd, ID>>,
        Maker: Copy
            + FnOnce(
                (
                    <Self::Schema as route::Own<'d>>::Ready,
                    &'env Self::State,
                    Timer,
                ),
            ) -> F,
        Timer: Copy,
        Case: Install<'d, F, Self::Task>,
    {
        let target = unsafe {
            ptr::addr_of_mut!(
                (*state
                    .cast::<DiscardedTaskFinished<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>>>(
                    ))
                .request
                .body
            )
        };
        let selected = state.cast::<DiscardedTaskInput<
            'd,
            Self::Tag,
            Self::Schema,
            conn::Id<'d, ID>,
            B,
            Frame,
        >>();
        let Input {
            tag,
            request: incoming::raw::Buffered {
                head: fields, body, ..
            },
            ingress,
            exchange,
            ..
        } = unsafe { &mut *selected };
        let exchange = *exchange;
        let complete = match progress {
            Err(error) => {
                let error = wire::Failure::from(error);
                let event = life.body(exchange);
                *tag = empty;
                let owner: slot::Occupied<
                    '_,
                    flow::raw::Receiver<'d, (), (), (), admit::Open, (), B>,
                > = unsafe {
                    slot::raw::Vacant::new(&mut *ptr::from_mut(body).cast()).assume_init()
                };
                drop(owner);
                unsafe {
                    ptr::drop_in_place(fields);
                }

                drop(event);
                exchange.retire(life, life::Outcome::Cancelled);
                unsafe {
                    ptr::drop_in_place(ingress);
                }
                turn.receive.ranges.clear();
                life.diagnostic(&error);
                turn.writer.output.reason = Some(error.body());
                return ControlFlow::Break(unsafe {
                    turn.idle(state, input, native, life, exchange.connection())
                });
            }
            Ok(complete) => complete,
        };
        turn.progress.body = deadline::Body::Progress;
        if complete.is_none() {
            input.consume_max(usize::MAX);
        }
        drop(life.body(exchange));
        let Some(complete) = complete else {
            return ControlFlow::Break(unsafe {
                turn.idle(state, input, native, life, exchange.connection())
            });
        };
        life.observe(life::Event::InputFinished(exchange));
        let mut event = life.body(exchange);
        *tag = empty;
        unsafe {
            ptr::drop_in_place(ingress);
        }

        let pointer = unsafe { ptr::addr_of_mut!((*selected).request.body) };
        let owner: slot::Occupied<'_, flow::raw::Receiver<'d, (), (), (), admit::Finished>> =
            match unsafe { flow::raw::Receiver::close_exact(pointer, complete.body_len) } {
                Ok(()) => unsafe {
                    slot::raw::Vacant::new(&mut *target.cast::<MaybeUninit<_>>()).assume_init()
                },
                Err(error) => {
                    let owner: slot::Occupied<
                        '_,
                        flow::raw::Receiver<'d, (), (), (), admit::Open, (), B>,
                    > = unsafe {
                        slot::raw::Vacant::new(&mut *pointer.cast::<MaybeUninit<_>>()).assume_init()
                    };
                    let reason = wire::Failure::task_body(error);
                    drop(owner);
                    unsafe {
                        ptr::drop_in_place(fields);
                    }
                    drop(event);
                    exchange.retire(life, life::Outcome::Rejected);
                    turn.writer.capture = Default::default();
                    turn.writer.output.reason = Some(reason);
                    return ControlFlow::Break(unsafe {
                        turn.idle(state, input, native, life, exchange.connection())
                    });
                }
            };
        let fields = unsafe { ptr::read(fields) };
        let (id, response) = unsafe { ((*selected).request.prefix, (*selected).response) };
        let request = <Self::Schema as route::Own<'d>>::finish(fields, owner, (), id);
        credit::Mutation::BuildReady.record(&mut event);
        drop(event);
        unsafe {
            install_task::<OP, true, Q, N, Self, ID, W, L, _, Timer, Maker, F, Case>(
                state,
                turn,
                input,
                life,
                pool,
                case,
                quota,
                (),
                exchange,
                id,
                response,
                complete.consumed,
                request,
                maker,
                app,
                timer,
                native,
            )
        }
    }
}

/// # Safety
/// State, input, and native are the issuing owners of this selected request.
unsafe fn install_task<
    'env,
    'd,
    'pool,
    'brand,
    'store,
    'out,
    'a,
    'w,
    const OP: usize,
    const ADVANCE: bool,
    const Q: usize,
    const N: usize,
    D,
    ID,
    W,
    L,
    Source,
    Timer,
    Maker,
    F,
    Case,
>(
    state: *mut D::Request,
    turn: &mut Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    pool: &'pool mut StreamPool<'brand, 'store, 'd, D::Task, ID, N>,
    case: Case,
    mut quota: [&mut u32; Q],
    source: Source,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    id: request::Id<'d>,
    response: Context,
    consumed: usize,
    request: <D::Schema as route::Own<'d>>::Ready,
    maker: &Maker,
    app: &'env D::State,
    timer: &Timer,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Head<'env, 'd, ID, W, L, OP>,
    D::Schema: route::Own<'d>,
    D::Activity: self::Activity<Id<'brand, 'd, ID>>,
    Case: Install<'d, F, D::Task>,
    Maker: Copy + FnOnce((<D::Schema as route::Own<'d>>::Ready, &'env D::State, Timer)) -> F,
    Timer: Copy,
{
    const {
        assert!(Q <= 1);
    }
    let (mut admitted, case) = match Reserve::reserve((pool, case), &quota) {
        Ok(admitted) => admitted,
        Err(reason) => {
            drop(request);
            exchange.retire(life, life::Outcome::Rejected);
            turn.writer.capture = Default::default();
            turn.writer.output.reason = Some(reason);
            drop(source);
            return ControlFlow::Break(unsafe {
                turn.idle(state, input, native, life, exchange.connection())
            });
        }
    };
    let mut future = ManuallyDrop::new((*maker)((request, app, *timer)));
    let future =
        unsafe { slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *future).cast()).assume_init() };
    drop(
        case.start(admitted.vacant(), future, id, response)
            .into_uninit(),
    );
    // SAFETY: the selected constructor initialized this exact admission without pinning.
    let (key, member) = unsafe { admitted.publish() };
    for credit in &mut quota {
        **credit -= 1;
    }
    <D::Activity as self::Activity<_>>::park(&mut turn.writer.output.active, key);
    life.observe(life::Event::TaskAdmitted(exchange));
    if ADVANCE {
        input.consume_max(consumed);
        turn.receive.ranges.clear();
    }
    turn.writer.connection = turn.writer.connection.join(response.connection());
    turn.writer.capture = Default::default();
    drop(source);
    drop(member);
    ControlFlow::Break(unsafe { turn.idle(state, input, native, life, exchange.connection()) })
}

/// # Safety
/// The origin and fields belong to this route's selected request storage.
unsafe fn finish_head<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'env,
    'd,
    'out,
    'a,
    'w,
    const FRESH: bool,
    const OP: usize,
    ID,
    W,
    L,
    D,
    O,
>(
    core: Pin<&mut D>,
    origin: O,
    end: field::End,
    fields: <D::Schema as request::Fields>::RawHeaders,
    permit: D::Admission,
    canon: Fields,
    params: <D::Schema as route::Schema>::RawParams,
    state: *mut D::Request,
    turn: &mut Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    life: &mut L,
    clock: &date::Clock,
    id: conn::Id<'d, ID>,
    app: &'env D::State,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Head<'env, 'd, ID, W, L, OP>,
    O: ReadHead<'input, 'cursor, 'fresh, FRESH, D::Schema, D::Storage, D::Line>,
    O::Head: Check<'d, D::State, D::Guard, D::Method> + Borrow<D::Input<O::Wire>>,
    wire::Failure: From<<D::Admission as head::Admission>::Error>,
{
    let head = origin.head();
    let parts = Borrow::<line::Parts>::borrow(head);
    let admitted: Result<
        _,
        head::Error<
            <D::Schema as request::Fields>::Error,
            <D::Admission as head::Admission>::Error,
        >,
    > = 'admit: {
        let framing =
            match canon.admit_target(parts.plan(), parts.version(), target::Policy::Require) {
                Ok(value) => value,
                Err(error) => break 'admit Err(head::Error::Target(error)),
            };
        if let Err(error) = canon.transition(D::RESPONSE, parts.version()) {
            break 'admit Err(head::Error::Method(error));
        }
        let layout = match framing.layout(parts.target_span(), canon.routing.host_span()) {
            Ok(value) => value,
            Err(error) => break 'admit Err(head::Error::Layout(error)),
        };
        if canon.message.has_other_transfer_coding() {
            break 'admit Err(head::Error::UnsupportedTransferEncoding);
        }
        Ok((framing, layout))
    };
    let (framing, layout) = match admitted {
        Ok(value) => value,
        Err(error) => {
            let (input, source) = origin.into_parts();
            return unsafe { reject_head(state, turn, input, life, id, source, error, native) };
        }
    };
    let protocol = match D::admitted::<O::Wire, _>(permit, head, &framing, &canon) {
        Ok(value) => value,
        Err(error) => {
            let (input, source) = origin.into_parts();
            return unsafe {
                reject_head(
                    state,
                    turn,
                    input,
                    life,
                    id,
                    source,
                    head::Error::<<D::Schema as request::Fields>::Error, _>::Admission(error),
                    native,
                )
            };
        }
    };
    let connect = if canon.routing.connection().is_persistent(parts.version()) {
        Connection::KeepAlive
    } else {
        Connection::Close
    };
    let response = Context::new(D::RESPONSE, parts.version())
        .with_connection(connect)
        .with_coding(canon.message.coding());
    let stamp = if D::WANT_DATE || <O::Head as Check<'d, D::State, D::Guard, D::Method>>::ACTIVE {
        Some(clock.load())
    } else {
        None
    };
    let req_id = match D::next(core.as_ref()) {
        Ok(req_id) => req_id,
        Err(reason) => {
            let (input, source) = origin.into_parts();
            let exchange = life.open(&mut turn.writer.output.session, id);
            return ControlFlow::Break(unsafe {
                turn.reject(
                    state,
                    input,
                    life,
                    id,
                    exchange,
                    source,
                    reason.into(),
                    native,
                )
            });
        }
    };
    'guard: {
        let written = {
            let checked = Check::<'d, D::State, D::Guard, D::Method>::check(head, D::METHOD, app);
            match checked {
                ControlFlow::Continue(()) => break 'guard,
                ControlFlow::Break(reply) => <<D::Guard as guard::Guard<D::State>>::Reply<
                    '_,
                    'd,
                    (),
                > as dispatch::Response<'_, 'd>>::consume(
                    reply,
                    output::Encoder::<_, _, _, _, false> {
                        native,
                        date: Headers {
                            value: match &stamp {
                                Some(stamp) => Some(stamp.as_bytes()),
                                None => None,
                            },
                            server: Server::Include,
                            response: response.with_connection(Connection::Close),
                        },
                        mode: output::Mode::<()>::Plain,
                        id: None,
                        capture: &mut turn.writer.capture,
                        stream: (),
                    },
                ),
            }
        };
        let (input, source) = origin.into_parts();
        return ControlFlow::Break(unsafe {
            finish_guard(
                state,
                turn,
                input,
                life,
                id,
                if FRESH {
                    end.wire_len().get() as usize
                } else {
                    0
                },
                source,
                written,
            )
        });
    }
    let date = D::date(match &stamp {
        Some(stamp) => Some(stamp.as_bytes()),
        None => None,
    });
    let exchange = life.open(&mut turn.writer.output.session, id);
    let start = if FRESH {
        end.wire_len().get() as usize
    } else {
        0
    };
    unsafe {
        D::execute::<FRESH, O, O::Wire, O::Head>(
            core, origin, end, fields, params, framing, layout, response, protocol, req_id, date,
            exchange, start, state, turn, life, id, app, native,
        )
    }
}

fn admit_body<const EMPTY: bool>(
    framing: framing::RequestBody,
    maximum: usize,
) -> Result<framing::RequestBody<admit::Bound<NonZero<usize>>>, wire::Failure> {
    use admit::Bound;
    use framing::RequestBody;
    match framing {
        RequestBody::Fixed(declared) => {
            let bound =
                Bound::try_fixed(declared, maximum).map_err(|_| wire::Failure::PayloadTooLarge)?;
            if EMPTY {
                return Err(wire::Failure::BadRequest);
            }
            Ok(RequestBody::Fixed(bound))
        }
        RequestBody::Empty => Ok(RequestBody::Empty),
        RequestBody::Chunked => {
            if EMPTY {
                return Err(wire::Failure::BadRequest);
            }
            Ok(RequestBody::Chunked)
        }
    }
}

pub struct Writer<'a, 'd, A, S, C> {
    pub output: &'a mut Response<'d, A, S>,
    pub capture: C,
    pub connection: Connection,
    pub checkpoint: usize,
}

pub struct Turn<'a, 'd, A, S, T: switch::Engine<'d>, C> {
    pub receive: &'a mut Receiving,
    pub writer: Writer<'a, 'd, A, S, C>,
    pub transitions: &'a mut T,
    pub tail: &'a mut pump::Tail<T::Staged>,
    pub origin: usize,
    pub remaining: u32,
    pub progress: deadline::Progress,
}

impl<'d, A: Activity, S, T: switch::Engine<'d>, C: Default> Turn<'_, 'd, A, S, T, C> {
    /// # Safety
    /// State is the original live request, with no outstanding selected-field owners.
    pub unsafe fn pause_head<'out, 'n, 'w, ID, W, B, K, M, L, R: Request>(
        &mut self,
        state: *const R,
        input: &mut crate::Cursor<'_, '_>,
        mut native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        input.consume_max(usize::MAX);
        native.get_mut().truncate(self.writer.checkpoint);
        self.progress.head = deadline::Head::Pending;
        unsafe { self.idle(state, input, native, life, id) }
    }

    /// # Safety
    /// State is the original live request, with no outstanding selected-field owners.
    pub unsafe fn reject_line<'out, 'n, 'w, ID, W, B, K, M, L, R: Request>(
        &mut self,
        state: *const R,
        input: &mut crate::Cursor<'_, '_>,
        reason: Rejection<'d>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        let exchange = life.open(&mut self.writer.output.session, id);
        unsafe { self.reject(state, input, life, id, exchange, (), reason, native) }
    }

    /// # Safety
    /// State is the original request; Source holds its only remaining field ownership.
    pub unsafe fn reject<'out, 'n, 'w, ID, W, B, K, M, L, Source, R: Request>(
        &mut self,
        state: *const R,
        input: &mut crate::Cursor<'_, '_>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        source: Source,
        reason: Rejection<'d>,
        mut native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        self.receive.ranges.clear();
        reject::<_, L, true>(life, exchange, reason, &mut self.writer.output.reason);
        drop(source);
        native.get_mut().truncate(self.writer.checkpoint);
        self.writer.capture = <L::Response as Default>::default();
        unsafe { self.idle(state, input, native, life, id) }
    }

    pub(super) fn settle(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        staged: Option<T::Staged>,
    ) -> Result<(), pump::Reject> {
        *self.tail = input.settle(
            staged,
            self.origin,
            matches!(self.writer.connection, Connection::Close)
                || self.writer.output.reason.is_some(),
        )?;
        self.writer.output.connection = self.writer.connection;
        Ok(())
    }

    pub fn complete<'out, 'n, 'w, ID, W, B, K, M, const MEASURED: bool, L>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Full<'out, 'n, 'w, 'd, ID, W, B, K, M, MEASURED>,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        self.settle(input, None)?;
        Ok(publish(
            native,
            life,
            &mut self.writer.output.session,
            id,
            self.writer.connection,
        )
        .map(|()| Flow::Continue))
    }

    /// # Safety
    /// State is the original live request, with no outstanding selected-field owners.
    pub unsafe fn idle<'out, 'n, 'w, ID, W, B, K, M, L, R: Request>(
        &mut self,
        state: *const R,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        self.settle(input, None)?;
        if let Some(reason) = self.writer.output.reason {
            if native.written().get() == 0 {
                self.writer.output.reason = None;
                self.writer.output.connection = Connection::Close;
                self.writer.connection = Connection::Close;
                if !reason.is_empty() {
                    let native = write::raw::Output::stage(native, reason);
                    return Ok(publish(
                        native,
                        life,
                        &mut self.writer.output.session,
                        id,
                        self.writer.connection,
                    )
                    .map(|()| Flow::Continue));
                }
            }
            write::raw::Output::finish(native, self.writer.connection.into());
            return Ok(Ok(Flow::Continue));
        }
        let flow = if self.writer.output.active.is_active() {
            self.writer.connection = Connection::KeepAlive;
            Flow::Admitted
        } else {
            Flow::Continue
        };
        if unsafe { &*state }.has_work() && self.writer.checkpoint == 0 {
            write::raw::Output::finish_wake(native, self.writer.connection.into());
        } else {
            write::raw::Output::finish(native, self.writer.connection.into());
        }
        Ok(Ok(flow))
    }

    pub fn interim<'out, 'n, 'w, ID, W, B, K, M, L>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        self.settle(input, None)?;
        let reason = if let Some(reason) = self.writer.output.reason
            && native.written().get() == 0
        {
            self.writer.output.reason = None;
            self.writer.output.connection = Connection::Close;
            self.writer.connection = Connection::Close;
            reason
        } else {
            crate::CONTINUE_100
        };
        if reason.is_empty() {
            write::raw::Output::finish(native, self.writer.connection.into());
            Ok(Ok(Flow::Continue))
        } else {
            let native = write::raw::Output::stage(native, reason);
            Ok(publish(
                native,
                life,
                &mut self.writer.output.session,
                id,
                self.writer.connection,
            )
            .map(|()| Flow::Continue))
        }
    }

    pub fn flush<'out, 'n, 'w, ID, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        self.settle(input, None)?;
        write::raw::Output::finish(native, self.writer.connection.into());
        Ok(Ok(Flow::Continue))
    }

    pub fn stream<'out, 'n, 'w, ID, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        self.settle(input, None)?;
        let flow = if self.writer.output.reason.is_none() {
            self.writer.connection = Connection::KeepAlive;
            Flow::Admitted
        } else {
            Flow::Continue
        };
        write::raw::Output::finish(native, self.writer.connection.into());
        Ok(Ok(flow))
    }

    pub fn switched<'out, 'n, 'w, ID, W, B, K, M>(
        &mut self,
        input: &mut crate::Cursor<'_, '_>,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        staged: Result<T::Staged, pump::Reject>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy + 'd,
        M: exec::Mode,
    {
        let staged = match staged {
            Ok(staged) => staged,
            Err(error) => {
                input.clear();
                self.writer.output.connection = self.writer.connection;
                return Err(error);
            }
        };
        self.settle(input, Some(staged))?;
        write::raw::Output::finish(native, self.writer.connection.into());
        Ok(Ok(Flow::Continue))
    }
}
/// # Safety
/// State is the issuing request root and every selected field loan has ended before it is observed.
unsafe fn publish_response<
    'out,
    'a,
    'w,
    'd,
    const HEAD: bool,
    const POLLED: bool,
    const Q: usize,
    ID,
    W,
    L,
    D,
    Key,
    Member,
    Source,
>(
    outcome: Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        Full<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        (Key, Member),
    >,
    quota: [&mut u32; Q],
    state: *mut D::Request,
    turn: &mut Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    response: Context,
    consumed: usize,
    discard: usize,
    source: Source,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: Dispatch<'d, ID, W, L>,
    D::Activity: self::Activity<Key>,
{
    use sark_core::life::{
        self,
        response::{Capture, Record},
    };
    let mark = turn.writer.checkpoint;
    let native = match outcome {
        Written::Inline(mut native) => {
            if POLLED {
                drop(source);
                if HEAD {
                    life.observe(life::Event::InputFinished(exchange));
                }
                life.commit(
                    &mut turn.writer.output.session,
                    exchange,
                    0,
                    Default::default(),
                );
                exchange.retire(life, life::Outcome::Completed);
                if let Err(error) = input.advance(consumed) {
                    turn.receive.ranges.clear();
                    let cause = wire::Failure::Input(error);
                    life.diagnostic(&cause);
                    turn.writer.output.reason = Some(cause.body());
                    native.get_mut().truncate(mark);
                    turn.writer.capture = Default::default();
                    return ControlFlow::Break(unsafe {
                        turn.idle(state, input, native, life, id)
                    });
                }
                turn.receive.ranges.clear();
                turn.writer.connection = turn.writer.connection.join(response.connection());
                turn.writer.capture = Default::default();
                return ControlFlow::Continue(native);
            }
            if let Err(error) = turn.receive.advance::<HEAD, _, _>(
                life,
                exchange,
                input,
                &mut turn.writer.connection,
                consumed,
                discard,
                response.connection(),
            ) {
                session::reject::<_, _, HEAD>(
                    life,
                    exchange,
                    Rejection::Failed(wire::Failure::Input(error)),
                    &mut turn.writer.output.reason,
                );
                drop(source);
                native.get_mut().truncate(mark);
                turn.writer.capture = Default::default();
                return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
            }
            session::commit_inline(
                life,
                &mut turn.writer.output.session,
                exchange,
                &mut turn.writer.capture,
            );
            session::retire(life, exchange, &mut turn.writer.capture, source);
            return if discard == 0 || turn.receive.discard == 0 {
                ControlFlow::Continue(native)
            } else {
                ControlFlow::Break(turn.flush(input, native))
            };
        }
        Written::Fixed(mut native, body) => {
            if let Err(error) = turn.receive.advance::<HEAD, _, _>(
                life,
                exchange,
                input,
                &mut turn.writer.connection,
                consumed,
                discard,
                response.connection(),
            ) {
                session::reject::<_, _, HEAD>(
                    life,
                    exchange,
                    Rejection::Failed(wire::Failure::Input(error)),
                    &mut turn.writer.output.reason,
                );
                drop(source);
                native.get_mut().truncate(mark);
                turn.writer.capture = Default::default();
                return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
            }
            session::commit_fixed(
                life,
                &mut turn.writer.output.session,
                exchange,
                &mut turn.writer.capture,
                &body,
            );
            session::retire(life, exchange, &mut turn.writer.capture, source);
            if Sink::write_slice(&mut native.get_mut().header(), body.as_slice()).is_err() {
                return ControlFlow::Break(turn.complete(
                    input,
                    write::raw::Output::stage(native, body),
                    life,
                    id,
                ));
            }
            return if discard == 0 || turn.receive.discard == 0 {
                ControlFlow::Continue(native)
            } else {
                ControlFlow::Break(turn.flush(input, native))
            };
        }
        Written::External(native) => native,
        Written::Stream(mut native, (key, member)) => {
            for credit in quota {
                *credit -= 1;
            }
            <D::Activity as self::Activity<Key>>::park(&mut turn.writer.output.active, key);
            drop(source);
            if HEAD {
                life.observe(life::Event::InputFinished(exchange));
            }
            life.commit(
                &mut turn.writer.output.session,
                exchange,
                0,
                Default::default(),
            );
            life.observe(life::Event::TaskAdmitted(exchange));
            if let Err(error) = input.advance(consumed) {
                turn.receive.ranges.clear();
                let cause = wire::Failure::Input(error);
                life.diagnostic(&cause);
                turn.writer.output.reason = Some(cause.body());
                native.get_mut().truncate(mark);
                turn.writer.capture = Default::default();
                drop(member);
                return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
            }
            turn.receive.ranges.clear();
            turn.writer.connection = turn.writer.connection.join(response.connection());
            turn.writer.capture = Default::default();
            drop(member);
            return ControlFlow::Break(turn.stream(input, native));
        }
        Written::Rejected(mut native, cause) => {
            if POLLED {
                drop(source);
                session::reject::<_, _, HEAD>(
                    life,
                    exchange,
                    Rejection::Failed(cause),
                    &mut turn.writer.output.reason,
                );
            } else if HEAD {
                session::reject::<_, _, HEAD>(
                    life,
                    exchange,
                    Rejection::Failed(cause),
                    &mut turn.writer.output.reason,
                );
                drop(source);
            } else {
                drop(cause);
                drop(source);
            }
            native.get_mut().truncate(mark);
            turn.writer.capture = Default::default();
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
        }
    };
    if let Err(error) = turn.receive.advance::<HEAD, _, _>(
        life,
        exchange,
        input,
        &mut turn.writer.connection,
        consumed,
        discard,
        response.connection(),
    ) {
        session::reject::<_, _, HEAD>(
            life,
            exchange,
            Rejection::Failed(wire::Failure::Input(error)),
            &mut turn.writer.output.reason,
        );
        drop(source);
        let mut native = write::raw::Output::clear(native);
        native.get_mut().truncate(mark);
        turn.writer.capture = Default::default();
        return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
    }
    match <L::Response as Capture<dispatch::Sync>>::record(&mut turn.writer.capture) {
        None => {
            session::retire(life, exchange, &mut turn.writer.capture, source);
            ControlFlow::Break(turn.complete(input, native, life, id))
        }
        Some(record) => {
            let fact = take(record);
            session::copied(life, exchange, fact);
            let (native, len, charge) = write::raw::Output::measure(native);
            let linked = match fact {
                Record::Linked => charge,
                Record::Copied(_) | Record::None => Default::default(),
            };
            life.commit_link(
                &mut turn.writer.output.session,
                exchange,
                len,
                charge,
                linked,
            );
            session::retire(life, exchange, &mut turn.writer.capture, source);
            ControlFlow::Break(turn.complete(input, native, life, id))
        }
    }
}

/// # Safety
/// All selected request-field loans have ended before state is observed.
unsafe fn publish_connect<
    'env,
    'out,
    'a,
    'w,
    'd,
    const HEAD: bool,
    const FAMILY: usize,
    const OP: usize,
    ID,
    W,
    L,
    D,
    Source,
>(
    outcome: Result<<D::Route as duplex::Route<'env, D::State>>::Session, wire::Failure>,
    state: *mut D::Request,
    turn: &mut Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    response: Context,
    consumed: usize,
    source: Source,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: Head<'env, 'd, ID, W, L, OP>,
    D::Route: duplex::Route<'env, D::State>,
    D: duplex::Construct<<D::Route as duplex::Route<'env, D::State>>::Session, FAMILY>,
    <D as duplex::Construct<<D::Route as duplex::Route<'env, D::State>>::Session, FAMILY>>::Output:
        duplex::Session<'d>,
    D::Switch: switch::Engine<
            'd,
            Raw = machine::Machine<
                'd,
                <D as duplex::Construct<
                    <D::Route as duplex::Route<'env, D::State>>::Session,
                    FAMILY,
                >>::Output,
            >,
        >,
{
    let raw = match outcome {
        Ok(session) => machine::Machine::new(<D as duplex::Construct<
            <D::Route as duplex::Route<'env, D::State>>::Session,
            FAMILY,
        >>::construct(session)),
        Err(error) => {
            drop(source);
            if HEAD {
                return ControlFlow::Break(unsafe {
                    turn.reject(
                        state,
                        input,
                        life,
                        id,
                        exchange,
                        (),
                        Rejection::Failed(error),
                        native,
                    )
                });
            }
            session::reject::<_, _, false>(
                life,
                exchange,
                Rejection::Failed(error),
                &mut turn.writer.output.reason,
            );
            native.get_mut().truncate(turn.writer.checkpoint);
            turn.writer.capture = Default::default();
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, life, id) });
        }
    };
    ControlFlow::Break(unsafe {
        finish_duplex::<
            HEAD,
            false,
            D::Request,
            D::Activity,
            D::Switch,
            ID,
            W,
            D::Frame,
            D::Mode,
            L,
            _,
        >(
            state, turn, input, life, id, exchange, response, consumed, source, raw, native,
        )
    })
}

type ReceivingHead<Q, H, Line, A> = Header<
    <H as wire::raw::Storage<Q, Line>>::Source,
    <H as wire::raw::Storage<Q, Line>>::Token,
    <Q as request::Fields>::RawHeaders,
    A,
    <Q as route::Schema>::RawParams,
    Flags,
>;

type TaskInput<'d, Tag, R, K, B, Frame> = Input<
    Tag,
    Context,
    exchange::Id<K, u64>,
    credit::raw::Account,
    incoming::raw::Buffered<
        (),
        <R as route::Own<'d>>::Fields,
        flow::raw::Receiver<
            'd,
            <R as route::Own<'d>>::Codec,
            (),
            (),
            admit::Open,
            <<<R as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Credit,
            B,
        >,
        request::Id<'d>,
    >,
    <<<R as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Ingress,
    Frame,
>;

type TaskRequest<'d, R, A> = incoming::raw::Buffered<
    (),
    <R as route::Own<'d>>::Fields,
    flow::raw::Receiver<'d, <R as route::Own<'d>>::Codec, (), (), admit::Finished, A>,
    request::Id<'d>,
>;

type TaskFinished<'d, Tag, R, K> =
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        credit::raw::Account,
        TaskRequest<
            'd,
            R,
            <<<R as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<
                'd,
            >>::Credit,
        >,
        (),
        (),
    >;

type TaskBuffered<'d, Tag, R, K> =
    Input<
        Tag,
        Context,
        exchange::Id<K, u64>,
        (),
        TaskRequest<
            'd,
            R,
            <<<R as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<
                'd,
            >>::Parts,
        >,
        (),
        (),
    >;

/// # Safety
/// The payload and head facts were admitted from this same input prefix.
unsafe fn buffer_task<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'ranges,
    'pages,
    'd,
    const FRESH: bool,
    Tag: Copy,
    Root,
    R,
    Line,
    O,
    B,
    K: Copy,
>(
    state: *mut Root,
    response: Context,
    exchange: exchange::Id<K, u64>,
    empty: Tag,
    finished: Tag,
    origin: &O,
    head_len: NonZero<u32>,
    layout: request::Layout,
    params: R::RawParams,
    raw: R::RawHeaders,
    id: request::Id<'d>,
    start: usize,
    consumed: usize,
    track: admit::Track<admit::Finished, B>,
    received: Payload<'ranges, 'pages, 'd, R::Codec>,
    scan: <<R::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Scan,
) -> Result<Poll<R::Ready>, Rejection<'d>>
where
    R: route::Own<'d>,
    R::Head: wire::raw::Storage<R, Line>,
    B: admit::Extent,
    O: ReadHead<'input, 'cursor, 'fresh, FRESH, R, R::Head, Line>,
{
    let input = origin.input();
    let len = received.len();
    if matches!(
        received,
        Payload::Empty | Payload::Inline(_) | Payload::Chunked(_) | Payload::Discarded(_)
    ) && (len == 0 || track.retention() == admit::Retention::Discarded)
        && let Some(ready) = R::empty_task()
    {
        unsafe { origin.borrowed(head_len, layout, params, raw) }?;
        return Ok(Poll::Ready(ready));
    }
    let (head, body) = 'buffer: {
        let (head, source) = match (received, track.retention()) {
            (Payload::Inline(_), admit::Retention::Retained) => {
                if FRESH {
                    let (owner, body) = <R::Head as wire::raw::Storage<R, Line>>::retain_pair(
                        input, start, consumed,
                    )?;
                    let head = unsafe {
                        <R::Head as wire::raw::Storage<R, Line>>::owned(owner, layout, params, raw)
                    }?;
                    (head, body)
                } else {
                    let hold = input.try_prefix(consumed).map_err(wire::Failure::Input)?;
                    let head = unsafe { origin.retained(head_len, layout, params, raw) }?;
                    (
                        head,
                        segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(
                            hold,
                        )),
                    )
                }
            }
            (Payload::Chunked(chunks), admit::Retention::Retained) => {
                let hold = input.try_prefix(consumed).map_err(wire::Failure::Input)?;
                let ranges =
                    unsafe { hold::raw::Set::from_parts(&hold, chunks.into_ranges(), len) };
                let source = ranges.try_retain().map_err(wire::Failure::View)?;
                let head = if FRESH {
                    let owner = <R::Head as wire::raw::Storage<R, Line>>::shared(&hold, head_len)?;
                    unsafe {
                        <R::Head as wire::raw::Storage<R, Line>>::owned(owner, layout, params, raw)
                    }
                } else {
                    unsafe { origin.retained(head_len, layout, params, raw) }
                }?;
                (head, source)
            }
            (Payload::Streamed(pages), _) => {
                let head = unsafe { origin.retained(head_len, layout, params, raw) }?;
                let body = match unsafe {
                    <<<R::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Ingress as flow::raw::Ingress<
                    'd,
                    <R::Codec as flow::raw::Codec<'d>>::Buffer,
                >>::into_body::<_>(pages, track, scan)
                } {
                    Ok(body) => body,
                    Err(rejected) => {
                        let (pages, error) = rejected.into_parts();
                        drop(head);
                        drop(pages);
                        return Err(Rejection::Failed(wire::Failure::Bind(BindError::Body(
                            error,
                        ))));
                    }
                };
                break 'buffer (head, body);
            }
            (
                Payload::Empty | Payload::Inline(_) | Payload::Chunked(_) | Payload::Discarded(_),
                _,
            ) => {
                let head = unsafe { origin.retained(head_len, layout, params, raw) }?;
                let body = track
                    .try_empty::<<R::Codec as flow::raw::Codec<'d>>::Buffer, (), ()>(scan)
                    .map_err(|rejected| wire::Failure::Bind(BindError::Body(rejected.discard())))?;
                break 'buffer (head, body);
            }
        };
        let body = match source {
            Some(source) => track
                .try_body::<<R::Codec as flow::raw::Codec<'d>>::Buffer, (), ()>(source)
                .map_err(|rejected| rejected.discard()),
            None => track
                .try_empty::<<R::Codec as flow::raw::Codec<'d>>::Buffer, (), ()>(scan)
                .map_err(|rejected| rejected.discard()),
        }
        .map_err(|error| wire::Failure::Bind(BindError::Body(error)))?;
        (head, body)
    };
    let fields = R::fields(head, id)
        .map_err(|error| Rejection::Close(wire::Failure::Route(R::reject(error)).body()))?;
    const {
        assert!(size_of::<Root>() >= size_of::<TaskBuffered<'d, Tag, R, K>>());
        assert!(align_of::<Root>() >= align_of::<TaskBuffered<'d, Tag, R, K>>());
    }
    let selected = state.cast::<TaskBuffered<'d, Tag, R, K>>();
    let output: slot::raw::Vacant<
        '_,
        TaskRequest<
            'd,
            R,
            <<R::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Parts,
        >,
    > = unsafe { slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request).cast()) };
    let request = incoming::raw::Buffered::buffered(output, fields, id, body, ())
        .map_err(|error| Rejection::Close(wire::Failure::Route(error).body()))?;
    drop(request.into_uninit());
    unsafe {
        ptr::addr_of_mut!((*selected).response).write(response);
        ptr::addr_of_mut!((*selected).exchange).write(exchange);
        ptr::addr_of_mut!((*selected).account).write(());
        ptr::addr_of_mut!((*selected).ingress).write(());
        ptr::addr_of_mut!((*selected).frame).write(());
        ptr::addr_of_mut!((*selected).tag).write(finished);
        poll_buffered::<Tag, R, K>(selected, empty)
    }
    .map_err(|error| Rejection::Close(wire::Failure::Route(error).body()))
}

unsafe fn poll_buffered<'d, Tag: Copy, R: route::Own<'d>, K: Copy>(
    selected: *mut TaskBuffered<'d, Tag, R, K>,
    empty: Tag,
) -> Result<Poll<R::Ready>, route::Reject> {
    let progress = unsafe { &mut (*selected).request.body }.poll(body::DEFAULT_BUILD_STEP_BUDGET);
    let part = match progress {
        Poll::Pending => return Ok(Poll::Pending),
        Poll::Ready(Ok(part)) => part,
        Poll::Ready(Err(error)) => {
            let error = <R::Codec as flow::raw::Codec<'d>>::reject(&error);
            unsafe {
                ptr::addr_of_mut!((*selected).tag).write(empty);
                ptr::drop_in_place(ptr::addr_of_mut!((*selected).request));
            }
            return Err(error);
        }
    };
    unsafe {
        ptr::addr_of_mut!((*selected).tag).write(empty);
        let owner: slot::Occupied<
            '_,
            TaskRequest<
                'd,
                R,
                <<R::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Parts,
            >,
        > = slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).request).cast())
            .assume_init();
        Ok(Poll::Ready(incoming::raw::Buffered::finish::<R>(
            owner, part,
        )))
    }
}

impl<'d, Tag: Copy, H, C, B, Frame, ID>
    Input<
        Tag,
        Context,
        exchange::Id<conn::Id<'d, ID>, u64>,
        credit::raw::Account,
        incoming::raw::Buffered<
            (),
            H,
            flow::raw::Receiver<
                'd,
                C,
                (),
                (),
                admit::Open,
                <C::Buffer as flow::raw::Buffer<'d>>::Credit,
                B,
            >,
            request::Id<'d>,
        >,
        <C::Buffer as flow::raw::Buffer<'d>>::Ingress,
        Frame,
    >
where
    C: flow::raw::Codec<'d>,
    B: admit::Extent,
    ID: Identity,
{
    pub unsafe fn work<'out, 'a, 'w, Root, Activity, Switch, W, F, M, L>(
        selected: slot::Occupied<'_, Self>,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Root,
        turn: &mut Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
        empty: Tag,
        next_tag: Tag,
        life: &mut L,
        native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
    >
    where
        'd: 'a + 'w,
        W: Spec + 'w + 'd,
        F: data::raw::Payload<'d>,
        M: exec::Mode,
        Switch: switch::Engine<'d>,
        Root: session::Request,
        Activity: self::Activity,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    {
        let mut selected = ManuallyDrop::new(selected.into_uninit());
        let selected = selected.get_mut().as_mut_ptr();
        let Input {
            tag,
            request: incoming::raw::Buffered {
                head: fields, body, ..
            },
            account,
            exchange,
            ingress,
            ..
        } = unsafe { &mut *selected };
        let exchange = *exchange;
        let outcome = account.scope(|mut ledger| {
            let mut event = life.body(exchange);
            let loan = unsafe { ledger.bind_mut(&mut *body) };
            match flow::raw::Codec::poll_open(
                loan,
                &mut ledger,
                &mut event,
                body::DEFAULT_BUILD_STEP_BUDGET,
            ) {
                Poll::Pending => Ok(Poll::Pending),
                Poll::Ready(Ok(())) => {
                    *tag = next_tag;
                    Ok(Poll::Ready(()))
                }
                Poll::Ready(Err(error)) => {
                    let reason = wire::Failure::Route(C::reject(&error)).body();
                    *tag = empty;
                    let loan = unsafe { ledger.bind_mut(&mut *body).into_slot() };
                    let release = loan.release();
                    unsafe {
                        ptr::drop_in_place(fields);
                    }
                    let reason = match release.try_abandon(&mut ledger, event) {
                        Ok(()) => reason,
                        Err(error) => wire::Failure::task_credit(error),
                    };
                    life.reject(exchange);
                    unsafe {
                        ptr::drop_in_place(ingress);
                    }
                    turn.receive.ranges.clear();
                    Err(reason)
                }
            }
        });
        match outcome {
            Err(reason) => {
                turn.writer.output.reason = Some(reason);
                ControlFlow::Break(unsafe {
                    turn.idle(state, input, native, life, exchange.connection())
                })
            }
            Ok(Poll::Pending) => ControlFlow::Break(unsafe {
                turn.idle(state, input, native, life, exchange.connection())
            }),
            Ok(Poll::Ready(())) => {
                if input.as_ref().is_empty() {
                    ControlFlow::Break(unsafe {
                        turn.idle(state, input, native, life, exchange.connection())
                    })
                } else {
                    ControlFlow::Continue(native)
                }
            }
        }
    }
}

unsafe fn abandon_task<'d, C, P, B, H, O, E>(
    fields: *mut H,
    loan: credit::raw::Loan<
        slot::Occupied<
            '_,
            flow::raw::Receiver<'d, C, (), (), P, <C::Buffer as flow::raw::Buffer<'d>>::Credit, B>,
        >,
        O,
    >,
    ledger: &mut credit::raw::Ledger<'_, O>,
    event: E,
    reason: fixed::Body<'d>,
) -> fixed::Body<'d>
where
    C: flow::raw::Codec<'d>,
    P: admit::Phase,
    B: admit::Extent,
    O: credit::Origin,
    E: credit::Evidence,
{
    let release = loan.release();
    unsafe {
        ptr::drop_in_place(fields);
    }
    match release.try_abandon(ledger, event) {
        Ok(()) => reason,
        Err(error) => wire::Failure::task_credit(error),
    }
}

type DiscardedTaskInput<'d, Tag, R, K, B, Frame> = Input<
    Tag,
    Context,
    exchange::Id<K, u64>,
    (),
    incoming::raw::Buffered<
        (),
        <R as route::Own<'d>>::Fields,
        flow::raw::Receiver<'d, (), (), (), admit::Open, (), B>,
        request::Id<'d>,
    >,
    (),
    Frame,
>;

type DiscardedTaskFinished<'d, Tag, R, K> = Input<
    Tag,
    Context,
    exchange::Id<K, u64>,
    (),
    incoming::raw::Buffered<
        (),
        <R as route::Own<'d>>::Fields,
        flow::raw::Receiver<'d, (), (), (), admit::Finished>,
        request::Id<'d>,
    >,
    (),
    (),
>;

type DuplexRequest<'env, R, State> = <R as duplex::Route<'env, State>>::Request;
type DuplexCodec<'env, R, State> = <DuplexRequest<'env, R, State> as route::Schema>::Body;
type DuplexHead<'env, R, State> = <DuplexRequest<'env, R, State> as route::Schema>::Head;

unsafe fn finish_duplex<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    const HEAD: bool,
    const UPGRADE: bool,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
    S,
>(
    state: *mut Root,
    turn: &mut Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    response: Context,
    consumed: usize,
    source: S,
    raw: Switch::Raw,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, F>, L::TransportTag, M>,
) -> session::Completion
where
    ID: Identity,
    W: Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: session::Request,
    Activity: self::Activity,
    Switch: switch::Engine<'d>,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    use sark_http::h1::switch::Kind;
    drop(source);
    if HEAD {
        life.observe(life::Event::InputFinished(exchange));
    }
    life.commit(
        &mut turn.writer.output.session,
        exchange,
        0,
        Default::default(),
    );
    exchange.retire(life, life::Outcome::Completed);
    if let Err(error) = input.advance(consumed) {
        turn.receive.ranges.clear();
        let error = wire::Failure::Input(error);
        life.diagnostic(&error);
        turn.writer.output.reason = Some(error.body());
        drop(raw);
        native.get_mut().truncate(turn.writer.checkpoint);
        turn.writer.capture = Default::default();
        return unsafe { turn.idle(state, input, native, life, id) };
    }
    turn.receive.ranges.clear();
    let kind = if UPGRADE {
        Kind::Upgrade
    } else {
        Kind::Connect
    };
    let staged = match turn
        .transitions
        .try_stage(switch::Transition::new(kind, raw))
    {
        Ok(staged) => staged,
        Err(error) => {
            let reason = pump::Reject::Switch {
                actual: error.mode(),
                attempted: error.attempted(),
            };
            drop(error);
            native.get_mut().truncate(turn.writer.checkpoint);
            turn.writer.capture = Default::default();
            return turn.switched(input, native, Err(reason));
        }
    };
    turn.writer.capture = Default::default();
    if !UPGRADE {
        let body = fixed::Body::new(response.version().connect());
        if Sink::write_slice(&mut native.get_mut().header(), body.as_slice()).is_err() {
            let native = write::raw::Output::stage(native, body);
            turn.settle(input, Some(staged))?;
            return Ok(session::publish(
                native,
                life,
                &mut turn.writer.output.session,
                id,
                turn.writer.connection,
            )
            .map(|()| super::Flow::Continue));
        }
    }
    turn.switched(input, native, Ok(staged))
}

fn open_duplex_value<'value, 'env, 'd: 'env, R, State, O, V>(
    parsed: &HeadData<DuplexRequest<'env, R, State>, O>,
    value: &'value mut V,
    app: &'env State,
) -> Result<R::Session, wire::Failure>
where
    R: duplex::Route<'env, State>,
    R::Session: duplex::Session<'d>,
    O: request::Source,
    DuplexRequest<'env, R, State>: route::Project<'d, &'value mut V>,
{
    let result = {
        match <DuplexRequest<'env, R, State> as route::Project<'d, &'value mut V>>::try_view::<O>(
            parsed, value,
        ) {
            Ok(input) => Ok(R::open::<O, &'value mut V, ()>(input, app)),
            Err(error) => Err(wire::Failure::Route(
                <DuplexRequest<'env, R, State> as route::Project<'d, &'value mut V>>::reject(error),
            )),
        }
    };
    result
}

fn task_ready<C: Copy, L: sequence::Mode<C>, const FRESH: bool, const SLOTS: usize>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
) {
    if FRESH {
        life.observe(life::Event::TaskPollReady(exchange));
    }
    if !FRESH || SLOTS != 0 {
        if let Some(observer) = life.observer() {
            life::Observer::audit(
                observer,
                exchange.connection(),
                Snapshot::default().task_slots(SLOTS),
            );
        }
    }
}

/// # Safety
/// The supplied members have no live value; N is zero or one.
unsafe fn task_release<Flat, Domain, Activity: Default, const N: usize, const Q: usize>(
    members: [slab::raw::Anchored<'_, Flat, Domain>; N],
    active: &mut Activity,
    quota: [&mut u32; Q],
) {
    const {
        assert!(N <= 1 && Q <= 1 && (N != 0 || Q == 0));
    }
    for member in members {
        unsafe {
            member.release();
        }
    }
    if N != 0 {
        *active = Activity::default();
        for credit in quota {
            *credit += 1;
        }
    }
}

unsafe fn task_inline<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    ID,
    W,
    B,
    M,
    L,
    Flat,
    Domain,
    Activity,
    const FRESH: bool,
    const N: usize,
    const Q: usize,
    const LENGTH: usize,
>(
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    capture: &mut L::Response,
    connect: Connection,
    members: [slab::raw::Anchored<'_, Flat, Domain>; N],
    active: &mut Activity,
    quota: [&mut u32; Q],
    length: [&fixed::Body<'d>; LENGTH],
) where
    ID: Identity,
    W: Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Activity: Default,
{
    const {
        assert!(LENGTH <= 1);
    }
    match Capture::<dispatch::Sync>::record(capture) {
        None => {
            unsafe {
                task_release(members, active, quota);
            }
            write::raw::Output::finish(native, connect.into());
            task_ready::<_, _, FRESH, 0>(life, exchange);
        }
        Some(record) => {
            let copied = session::copied(life, exchange, take(record));
            let len = if LENGTH == 0 { copied } else { length[0].len() };
            let empty = hold::Charge::default();
            unsafe {
                task_release(members, active, quota);
            }
            write::raw::Output::finish(native, connect.into());
            task_ready::<_, _, FRESH, 0>(life, exchange);
            life.commit_link(session, exchange, len, empty, empty);
            life.accept(session, exchange, empty);
        }
    }
    exchange.retire(life, life::Outcome::Completed);
}

unsafe fn task_external<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    ID,
    W,
    B,
    M,
    L,
    Flat,
    Domain,
    Activity,
    const FRESH: bool,
    const N: usize,
    const Q: usize,
>(
    native: Full<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    capture: &mut L::Response,
    connect: Connection,
    members: [slab::raw::Anchored<'_, Flat, Domain>; N],
    active: &mut Activity,
    quota: [&mut u32; Q],
) -> Result<(), Failure>
where
    ID: Identity,
    W: Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Activity: Default,
{
    match Capture::<dispatch::Sync>::record(capture) {
        None => {
            let tag = L::TransportTag::default();
            unsafe {
                task_release(members, active, quota);
            }
            write::raw::Output::try_publish(native, tag, connect.into())?;
            task_ready::<_, _, FRESH, 0>(life, exchange);
        }
        Some(record) => {
            let fact = take(record);
            session::copied(life, exchange, fact);
            let (native, len, charge) = write::raw::Output::measure(native);
            let linked = match fact {
                Record::Linked => charge,
                Record::Copied(_) | Record::None => hold::Charge::default(),
            };
            let tag = if charge.resident_bytes != 0 {
                life.tag(exchange, charge)
            } else {
                L::TransportTag::default()
            };
            unsafe {
                task_release(members, active, quota);
            }
            write::raw::Output::try_publish(native, tag, connect.into())?;
            task_ready::<_, _, FRESH, 0>(life, exchange);
            life.commit_link(session, exchange, len, charge, linked);
            life.accept(session, exchange, charge);
        }
    }
    exchange.retire(life, life::Outcome::Completed);
    Ok(())
}

/// # Safety
/// Non-Stream results leave each member uninitialized. Stream has installed its
/// actual Body variant, and N is one in that case.
unsafe fn task_complete<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    ID,
    W,
    B,
    M,
    L,
    Flat,
    Domain,
    Activity,
    Key,
    const FRESH: bool,
    const N: usize,
    const Q: usize,
>(
    result: Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
        Full<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
        Key,
    >,
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    capture: &mut L::Response,
    connect: &mut Connection,
    mark: usize,
    members: [slab::raw::Anchored<'_, Flat, Domain>; N],
    active: &mut Activity,
    quota: [&mut u32; Q],
) -> Result<(), Failure>
where
    ID: Identity,
    W: Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Activity: Default,
{
    match result {
        Written::Inline(native) => unsafe {
            task_inline::<_, _, _, _, _, _, _, _, FRESH, N, Q, 0>(
                native,
                life,
                session,
                exchange,
                capture,
                *connect,
                members,
                active,
                quota,
                [],
            );
        },
        Written::Fixed(mut native, body) => {
            if native
                .get_mut()
                .header()
                .write_slice(body.as_slice())
                .is_ok()
            {
                unsafe {
                    task_inline::<_, _, _, _, _, _, _, _, FRESH, N, Q, 1>(
                        native,
                        life,
                        session,
                        exchange,
                        capture,
                        *connect,
                        members,
                        active,
                        quota,
                        [&body],
                    );
                }
            } else {
                let native = write::raw::Output::stage(native, body);
                unsafe {
                    task_external::<_, _, _, _, _, _, _, _, FRESH, N, Q>(
                        native, life, session, exchange, capture, *connect, members, active, quota,
                    )?;
                }
            }
        }
        Written::External(native) => unsafe {
            task_external::<_, _, _, _, _, _, _, _, FRESH, N, Q>(
                native, life, session, exchange, capture, *connect, members, active, quota,
            )?;
        },
        Written::Stream(native, key) => {
            drop(key);
            write::raw::Output::finish_wake(native, (*connect).into());
            task_ready::<_, _, FRESH, 1>(life, exchange);
            let empty = hold::Charge::default();
            life.commit(session, exchange, 0, empty);
            life.accept(session, exchange, empty);
        }
        Written::Rejected(mut native, error) => {
            native.get_mut().truncate(mark);
            if !matches!(error, wire::Failure::Route(_)) {
                life.diagnostic(&error);
            }
            *connect = Connection::Close;
            let body = error.body();
            unsafe {
                task_release(members, active, quota);
            }
            if body.is_empty() {
                write::raw::Output::finish(native, (*connect).into());
            } else {
                let native = write::raw::Output::stage(native, body);
                write::raw::Output::try_publish(native, L::TransportTag::default(), (*connect).into())?;
            }
            task_ready::<_, _, FRESH, 0>(life, exchange);
            exchange.retire(life, life::Outcome::Rejected);
        }
    }
    Ok(())
}

fn stream_ready<C: Copy, L: sequence::Mode<C>, const FRESH: bool, const CHUNK: bool>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
) {
    if FRESH && CHUNK {
        life.observe(life::Event::TaskCancelled(exchange));
    } else {
        task_ready::<_, _, FRESH, 0>(life, exchange);
    }
}

fn stream_retire<
    'd,
    Flat,
    Domain,
    Activity: Default,
    ID: Identity,
    L,
    const FRESH: bool,
    const CHUNK: bool,
    const Q: usize,
>(
    member: slab::raw::Anchored<'_, Flat, Domain>,
    active: &mut Activity,
    quota: [&mut u32; Q],
    life: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    outcome: life::Outcome,
) -> ControlFlow<()>
where
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    member.discard();
    *active = Activity::default();
    for credit in quota {
        *credit += 1;
    }
    stream_ready::<_, _, FRESH, CHUNK>(life, exchange);
    exchange.retire(life, outcome);
    ControlFlow::Continue(())
}

fn frame_rejected<
    'w,
    'd: 'w,
    Flat,
    Domain,
    ID,
    W,
    M,
    L,
    const FRESH: bool,
    const CHUNK: bool,
    const Q: usize,
>(
    error: Rejected<payload::Frame<'d>, Failure>,
    tag: L::TransportTag,
    member: slab::raw::Anchored<'_, Flat, Domain>,
    live_tag: &mut u8,
    quota: [&mut u32; Q],
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    connect: &mut Connection,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, payload::Frame<'d>>, L::TransportTag, M>,
) -> ControlFlow<()>
where
    ID: Identity,
    W: Spec + 'w + 'd,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    let (value, cause) = error.into_parts();
    ctx.reject(conn::Failure::Write(cause));
    *connect = Connection::Close;
    ctx.close_after();
    drop(value);
    if let Some((owner, charge)) = life.transport(ctx.id(), tag) {
        life.unstage(session, owner, charge);
    }
    member.discard();
    *live_tag = 0;
    for credit in quota {
        *credit += 1;
    }
    stream_ready::<_, _, FRESH, CHUNK>(life, exchange);
    exchange.retire(life, life::Outcome::Rejected);
    ControlFlow::Continue(())
}

fn frame_deferred<
    'value,
    'w,
    'd: 'w,
    Flat,
    Domain,
    ID,
    W,
    M,
    L,
    const FRESH: bool,
    const CHUNK: bool,
    const Q: usize,
>(
    error: Rejected<
        slot::Occupied<
            'value,
            (
                egress::NonEmpty<payload::Frame<'d>, M::Bound>,
                L::TransportTag,
            ),
        >,
        Error,
    >,
    member: slab::raw::Anchored<'_, Flat, Domain>,
    live_tag: &mut u8,
    quota: [&mut u32; Q],
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    connect: &mut Connection,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, payload::Frame<'d>>, L::TransportTag, M>,
) -> ControlFlow<()>
where
    ID: Identity,
    W: Spec + 'w + 'd,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    let (value, cause) = error.into_parts();
    match cause {
        Error::Deferred(_) => {
            forget(value.into_uninit());
            *live_tag = 2;
            if !CHUNK {
                task_ready::<_, _, FRESH, 1>(life, exchange);
            }
            return ControlFlow::Break(());
        }
        Error::Closed => {}
        Error::Rejected(cause) => ctx.reject(conn::Failure::Write(Failure::Capacity(cause))),
        Error::Unavailable(cause) => ctx.reject(conn::Failure::Write(Failure::Reserve(cause))),
    }
    *connect = Connection::Close;
    ctx.close_after();
    let tag = value.1;
    drop(value);
    if let Some((owner, charge)) = life.transport(ctx.id(), tag) {
        life.unstage(session, owner, charge);
    }
    member.discard();
    *live_tag = 0;
    for credit in quota {
        *credit += 1;
    }
    stream_ready::<_, _, FRESH, CHUNK>(life, exchange);
    exchange.retire(life, life::Outcome::Rejected);
    ControlFlow::Continue(())
}

impl<'d, Key, B: Bound, Tag: Copy> Active<Key, (egress::NonEmpty<payload::Frame<'d>, B>, Tag)> {
    unsafe fn end<'w, Flat, Domain, ID, W, M, L, const FRESH: bool, const Q: usize>(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, Domain>,
        quota: [&mut u32; Q],
        life: &mut L,
        session: &mut L::Session,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        connect: &mut Connection,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, payload::Frame<'d>>, L::TransportTag, M>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
        Tag: 'd,
    {
        use write::body;
        let (live_tag, pending) = unsafe { self.pending() };
        let value = if *live_tag == 2 {
            *live_tag = 1;
            unsafe { slot::raw::Vacant::new(pending).assume_init() }
        } else {
            let value = payload::Frame::terminator();
            let charge = value.retention();
            let tag = life.tag(exchange, charge);
            life.stage(session, exchange, charge);
            let value = match body::prepare::<_, M::Bound>(value) {
                Ok(value) => value,
                Err(error) => {
                    return frame_rejected::<_, _, _, _, _, _, FRESH, false, Q>(
                        error, tag, member, live_tag, quota, life, session, exchange, connect, ctx,
                    );
                }
            };
            slot::raw::Vacant::new(pending).insert((value, tag))
        };
        let charge = value.0.as_inner().retention();
        if let Err(error) = ctx.try_send(value, driver) {
            return frame_deferred::<_, _, _, _, _, _, FRESH, false, Q>(
                error, member, live_tag, quota, life, session, exchange, connect, ctx,
            );
        }
        life.accept(session, exchange, charge);
        member.discard();
        *live_tag = 0;
        for credit in quota {
            *credit += 1;
        }
        if matches!(*connect, Connection::Close) {
            ctx.close_after();
        }
        task_ready::<_, _, FRESH, 0>(life, exchange);
        exchange.retire(life, life::Outcome::Completed);
        ControlFlow::Continue(())
    }

    /// # Safety
    /// child is this member's exact pinned stream projection; Active is its Task or Pending.
    /// destination installs only its typed End after the stream has been dropped.
    pub unsafe fn poll<
        'w,
        const ACTIVATE: bool,
        const FRESH: bool,
        const Q: usize,
        S,
        Flat,
        Domain,
        ID,
        W,
        M,
        L,
        End,
    >(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, Domain>,
        child: NonNull<S>,
        parent: NonNull<Flat>,
        end: End,
        quota: [&mut u32; Q],
        life: &mut L,
        session: &mut L::Session,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        connect: &mut Connection,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, payload::Frame<'d>>, L::TransportTag, M>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
        Tag: 'd,
        S: Stream<'d>,
        Flat: From<End>,
        End: Copy,
        S::Item: TryInto<Chunk<'d>, Error: Debug>,
    {
        use write::body;
        const {
            assert!(Q <= 1);
        }
        if ACTIVATE && ctx.pending() == egress::Pending::Present {
            return ControlFlow::Break(());
        }
        if matches!(self, Self::Pending { .. }) {
            let (live_tag, pending) = unsafe { self.pending() };
            *live_tag = 1;
            let value = unsafe { slot::raw::Vacant::new(pending).assume_init() };
            let charge = value.0.as_inner().retention();
            if let Err(error) = ctx.try_send(value, driver) {
                return frame_deferred::<_, _, _, _, _, _, FRESH, true, Q>(
                    error, member, live_tag, quota, life, session, exchange, connect, ctx,
                );
            }
            life.accept(session, exchange, charge);
        }
        loop {
            if L::ENABLED && ctx.work().remaining() == 0 {
                ctx.control().wake_target().wake();
                return ControlFlow::Break(());
            }
            let polled = {
                let mut cx = context::Context::new(ctx.control().wake_target(), ctx.work(), driver);
                match cx.try_continue() {
                    context::Continue::Exhausted => Poll::Pending,
                    context::Continue::Permit(permit) => {
                        let admit = cx.admitted(permit);
                        let pinned = unsafe { Pin::new_unchecked(&mut *child.as_ptr()) };
                        let polled = unsafe { context::raw::poll_next(pinned, admit) };
                        match polled {
                            Poll::Pending => Poll::Pending,
                            Poll::Ready(Some(item)) => Poll::Ready(Some(item.try_into())),
                            Poll::Ready(None) => {
                                unsafe {
                                    ptr::drop_in_place(child.as_ptr());
                                    parent.as_ptr().write(Flat::from(end));
                                }
                                Poll::Ready(None)
                            }
                        }
                    }
                }
            };
            match polled {
                Poll::Pending => {
                    life.observe(life::Event::TaskPollPending(exchange));
                    return ControlFlow::Break(());
                }
                Poll::Ready(None) => {
                    return unsafe {
                        self.end::<_, _, _, _, _, _, FRESH, Q>(
                            member, quota, life, session, exchange, connect, ctx, driver,
                        )
                    };
                }
                Poll::Ready(Some(Err(error))) => {
                    life.diagnostic(&error);
                    *connect = Connection::Close;
                    ctx.close_after();
                    return stream_retire::<_, _, _, _, _, FRESH, false, Q>(
                        member,
                        self,
                        quota,
                        life,
                        exchange,
                        life::Outcome::Rejected,
                    );
                }
                Poll::Ready(Some(Ok(item))) => {
                    let value = payload::Frame::chunk(item);
                    let charge = value.retention();
                    let tag = life.tag(exchange, charge);
                    life.stage(session, exchange, charge);
                    let (live_tag, pending) = unsafe { self.pending() };
                    let value = match body::prepare::<_, M::Bound>(value) {
                        Ok(value) => value,
                        Err(error) => {
                            return frame_rejected::<_, _, _, _, _, _, FRESH, true, Q>(
                                error, tag, member, live_tag, quota, life, session, exchange,
                                connect, ctx,
                            );
                        }
                    };
                    let value = slot::raw::Vacant::new(pending).insert((value, tag));
                    let charge = value.0.as_inner().retention();
                    if let Err(error) = ctx.try_send(value, driver) {
                        return frame_deferred::<_, _, _, _, _, _, FRESH, true, Q>(
                            error, member, live_tag, quota, life, session, exchange, connect, ctx,
                        );
                    }
                    life.accept(session, exchange, charge);
                }
            }
        }
    }

    /// # Safety
    /// The member is its exact End variant and Active is the same Task or Pending.
    pub unsafe fn poll_end<'w, const ACTIVATE: bool, const Q: usize, Flat, Domain, ID, W, M, L>(
        &mut self,
        member: slab::raw::Anchored<'_, Flat, Domain>,
        quota: [&mut u32; Q],
        life: &mut L,
        session: &mut L::Session,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        connect: &mut Connection,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, payload::Frame<'d>>, L::TransportTag, M>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        M: exec::Mode<Bound = B>,
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
        Tag: 'd,
    {
        const {
            assert!(Q <= 1);
        }
        if ACTIVATE && ctx.pending() == egress::Pending::Present {
            return ControlFlow::Break(());
        }
        unsafe {
            self.end::<_, _, _, _, _, _, false, Q>(
                member, quota, life, session, exchange, connect, ctx, driver,
            )
        }
    }

    pub fn cancel<ID: Identity, L>(
        &mut self,
        life: &mut L,
        session: &mut L::Session,
        id: conn::Id<'d, ID>,
    ) where
        L: sequence::Mode<conn::Id<'d, ID>, TransportTag = Tag>,
    {
        if matches!(self, Self::Pending { .. }) {
            let (live_tag, pending) = unsafe { self.pending() };
            *live_tag = 1;
            let value = unsafe { slot::raw::Vacant::new(pending).assume_init() };
            let tag = value.1;
            drop(value);
            if let Some((owner, charge)) = life.transport(id, tag) {
                life.unstage(session, owner, charge);
            }
        }
    }
}

#[derive(Default)]
pub struct Receiving {
    pub chunked: wire::raw::Chunked,
    pub ranges: ingress::Ranges,
    pub(super) discard: usize,
}

impl Receiving {
    /// # Safety
    /// The empty route root has the supplied Fixed/Chunked layouts and tags.
    /// Its ranges and state are the original disjoint fields; head facts retain their issuer.
    unsafe fn buffered<
        'root,
        'ranges,
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'd: 'root,
        const FRESH: bool,
        const FULL: bool,
        const BUILD: bool,
        Tag: Copy,
        Root,
        Q,
        P,
        Line,
        O,
        K: Copy,
        E,
    >(
        &'ranges mut self,
        state: &'root mut Root,
        origin: &O,
        head_len: NonZero<u32>,
        layout: request::Layout,
        params: Q::RawParams,
        raw: Q::RawHeaders,
        response: Context,
        exchange: exchange::Id<K, u64>,
        id: P::Id,
        start: usize,
        framing: framing::RequestBody<admit::Bound<NonZero<usize>>>,
        maximum: usize,
        limits: &chunk::Limit,
        scan: &mut <<P::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::Scan,
        empty: Tag,
        tag_fix: Tag,
        tag_dyn: Tag,
        work_fix: P::Work<Tag>,
        work_dyn: P::Work<Tag>,
        proof: E,
    ) -> Result<Option<(usize, Payload<'ranges, 'root, 'd, P::Codec>)>, Rejection<'d>>
    where
        Q: route::Schema,
        P: Buffering<'d, Q>,
        Q::Head: wire::raw::Storage<Q, Line>,
        E: credit::Evidence,
        O: ReadHead<'input, 'cursor, 'fresh, FRESH, Q, Q::Head, Line>,
    {
        let input = origin.input();
        let Self {
            chunked, ranges, ..
        } = self;
        let root = ptr::from_mut(state);
        let complete = match framing {
            framing::RequestBody::Empty => (start, Payload::Empty),
            framing::RequestBody::Fixed(bound)
                if !FULL
                    && <<P::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::INTAKE
                        == body::Intake::Discard =>
            {
                (start, Payload::Inline(bound))
            }
            framing::RequestBody::Fixed(bound) => {
                let total = start
                    .checked_add(bound.declared().get())
                    .ok_or(wire::Failure::PayloadTooLarge)?;
                match input.as_slice().get(start..total) {
                    Some(bytes) => {
                        <<P::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::scan(
                            scan, bytes,
                        );
                        (total, Payload::Inline(bound))
                    }
                    None => {
                        let selected = root.cast::<BufferedSlot<
                            'd,
                            Q,
                            P,
                            Tag,
                            K,
                            NonZero<usize>,
                            wire::raw::Fixed,
                        >>();
                        let mut pages = unsafe {
                            slot::raw::Vacant::new(
                                &mut *ptr::addr_of_mut!((*selected).ingress).cast::<MaybeUninit<
                                    <<P::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<
                                        'd,
                                    >>::Ingress,
                                >>(
                                ),
                            )
                        };
                        let bytes = input
                            .as_slice()
                            .get(start..)
                            .ok_or(wire::Failure::BadRequest)?;
                        let used = input.as_slice().len();
                        let declared = bound.declared();
                        let left = NonZero::<usize>::MIN.saturating_add(total - used - 1);
                        let frame = unsafe {
                            wire::raw::Fixed::begin::<P::Codec>(
                                bytes,
                                declared,
                                left,
                                scan,
                                pages.get_mut(),
                                ranges,
                            )
                        }
                        .map_err(wire::Failure::Fixed)?;
                        // SAFETY: begin initialized this same slot before returning Ok.
                        let pages = unsafe { pages.assume_init() };
                        let fields = unsafe { origin.retained(head_len, layout, params, raw) }?;
                        let track =
                            admit::Track::new(
                                bound,
                                <<P::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<
                                    'd,
                                >>::INTAKE
                                    .retention(),
                            );
                        unsafe {
                            P::initialize::<BUILD, Tag, _, _, _, _>(
                                selected, pages, fields, *scan, track, response, exchange, id,
                                frame, empty, tag_fix, work_fix, proof,
                            )
                        }?;
                        return Ok(None);
                    }
                }
            }
            framing::RequestBody::Chunked => {
                let selected = root.cast::<BufferedSlot<'d, Q, P, Tag, K, usize, ()>>();
                let mut pages = unsafe {
                    slot::raw::Vacant::new(
                            &mut *ptr::addr_of_mut!((*selected).ingress).cast::<MaybeUninit<
                                <<P::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<
                                    'd,
                                >>::Ingress,
                            >>(
                            ),
                        )
                };
                let parsed = unsafe {
                    chunked.decode::<P::Codec>(
                        input,
                        start,
                        maximum,
                        limits,
                        scan,
                        pages.get_mut(),
                        ranges,
                    )
                }
                .map_err(wire::Failure::Chunk)?;
                // SAFETY: decode initialized this same slot before returning either successful outcome.
                let pages = unsafe { pages.assume_init() };
                match parsed {
                    Some((consumed, flow)) => {
                        let payload = unsafe { chunked.payload::<P::Codec>(flow, pages, ranges) }
                            .map_err(wire::Failure::Chunk)?;
                        (consumed, payload)
                    }
                    None => {
                        let fields = unsafe { origin.retained(head_len, layout, params, raw) }?;
                        let track =
                            admit::Plan::new(
                                <<P::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<
                                    'd,
                                >>::INTAKE
                                    .retention(),
                                maximum,
                                admit::Length::Unknown,
                            )
                            .try_open(maximum)
                            .map_err(wire::Failure::Admission)?;
                        unsafe {
                            P::initialize::<BUILD, Tag, _, _, _, _>(
                                selected,
                                pages,
                                fields,
                                *scan,
                                track,
                                response,
                                exchange,
                                id,
                                (),
                                empty,
                                tag_dyn,
                                work_dyn,
                                proof,
                            )
                        }?;
                        return Ok(None);
                    }
                }
            }
        };
        drop(proof);
        Ok(Some(complete))
    }

    /// # Safety
    /// selected is the same live Parts Input used to issue progress.
    unsafe fn resume<
        'd,
        Tag: Copy,
        B: admit::Extent,
        Frame,
        E,
        Q: route::Schema,
        K: Copy,
        L: sequence::Mode<K>,
    >(
        &mut self,
        storage: &mut slot::raw::Vacant<'_, BufferedInput<'d, Tag, Q, K, B, Frame>>,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        deferred: &mut Option<fixed::Body<'d>>,
        wire_len: &mut deadline::Body,
        life: &mut L,
        exchange: exchange::Id<K, u64>,
        empty: Tag,
    ) -> Option<Complete>
    where
        E: From<ingress::Error>,
        wire::Failure: From<E>,
    {
        let Self { ranges, .. } = self;
        let selected = storage.get_mut().as_mut_ptr();
        let Input {
            tag,
            request: incoming::raw::Buffered {
                head: fields, body, ..
            },
            ingress,
            ..
        } = unsafe { &mut *selected };
        let progress = match progress {
            Ok(Some(complete))
                if <Q::Body as flow::raw::Buffer<'d>>::INTAKE == body::Intake::Retain =>
            {
                // SAFETY: the successful parser completed this original ingress/ranges pair.
                match unsafe { flow::raw::Ingress::<'d, Q::Body>::flush(ingress, ranges) } {
                    Ok(()) => Ok(Some(complete)),
                    Err(error) => Err(E::from(error)),
                }
            }
            other => other,
        };
        let complete = match progress {
            Ok(complete) => complete,
            Err(error) => {
                let error = wire::Failure::from(error);
                unsafe {
                    abandon_buffered(tag, empty, fields, body, &mut life.body(exchange));
                }
                exchange.retire(life, life::Outcome::Cancelled);
                unsafe {
                    ptr::drop_in_place(ingress);
                }
                ranges.clear();
                life.diagnostic(&error);
                *deferred = Some(error.body());
                return None;
            }
        };
        *wire_len = deadline::Body::Progress;
        if complete.is_none() {
            input.consume_max(usize::MAX);
        }
        let mut event = life.body(exchange);
        if <Q::Body as flow::raw::Buffer<'d>>::INTAKE == body::Intake::Retain {
            if let Err(error) =
                flow::raw::Ingress::<'d, Q::Body>::append_to(ingress, body, &mut event)
            {
                let failure = match error {
                    flow::PushError::Body(error) => wire::Failure::Admission(error),
                    flow::PushError::Codec(error) => {
                        let (source, error) = error.into_parts();
                        drop(source);
                        wire::Failure::Assembly(error)
                    }
                };
                unsafe {
                    abandon_buffered(tag, empty, fields, body, &mut event);
                }
                drop(event);
                life.diagnostic(&failure);
                life.reject(exchange);
                unsafe {
                    ptr::drop_in_place(ingress);
                }
                ranges.clear();
                *deferred = Some(failure.body());
                return None;
            }
        }
        drop(event);
        complete
    }

    fn advance<const HEAD: bool, K: Copy, L: sequence::Mode<K>>(
        &mut self,
        life: &mut L,
        exchange: exchange::Id<K, u64>,
        rest: &mut crate::Cursor<'_, '_>,
        connect: &mut Connection,
        consumed: usize,
        discard: usize,
        next: Connection,
    ) -> Result<(), InputError> {
        if let Err(error) = rest.advance(consumed) {
            self.ranges.clear();
            return Err(error);
        }
        if discard != 0 {
            self.discard = discard - rest.consume_max(discard);
        }
        self.ranges.clear();
        *connect = connect.join(next);
        if HEAD {
            life.observe(life::Event::InputFinished(exchange));
        }
        Ok(())
    }
}

/// # Safety
/// Move source into the matching phase at place, keeping id/context unchanged.
/// Return that slot's sole destruction right, without pinning or other retained borrows.
pub unsafe trait Install<'d, F, Flat> {
    type Reply;

    fn start<'slot>(
        self,
        place: slot::raw::Vacant<'slot, Flat>,
        future: slot::Occupied<'_, F>,
        id: request::Id<'d>,
        response: Context,
    ) -> slot::Occupied<'slot, Flat>;

    fn defer<'slot>(
        self,
        place: slot::raw::Vacant<'slot, Flat>,
        reply: slot::Occupied<'_, Self::Reply>,
        id: request::Id<'d>,
        response: Context,
    ) -> slot::Occupied<'slot, Flat>;
}
pub struct Response<'d, A, S> {
    pub active: A,
    pub session: S,
    pub reason: Option<fixed::Body<'d>>,
    pub connection: Connection,
}

impl<'d, A, S> Response<'d, A, S> {
    pub(super) fn send<'w, ID, W, B, K, M>(
        &mut self,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, K, M>,
        driver: &mut driver::Local<'d>,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'w + 'd,
        B: data::raw::Payload<'d> + 'd,
        K: Copy + Default + 'd,
        M: exec::Mode,
    {
        use dope::manifold::network::listener::conn::write::body;

        let Some(reason) = self.reason else {
            return ControlFlow::Continue(());
        };
        self.connection = Connection::Close;
        let failure = 'write: {
            if reason.is_empty() {
                break 'write None;
            }
            let value = match body::prepare::<_, M::Bound>(reason.as_slice()) {
                Ok(value) => value,
                Err(error) => {
                    let (_, cause) = error.into_parts();
                    break 'write Some(cause);
                }
            };
            let mut pending = MaybeUninit::uninit();
            let value = slot::raw::Vacant::new(&mut pending).insert((value, K::default()));
            match ctx.try_send(value, driver) {
                Ok(()) => None,
                Err(error) => {
                    let (value, cause) = error.into_parts();
                    drop(value);
                    match cause {
                        body::Error::Deferred(_) => return ControlFlow::Break(()),
                        body::Error::Closed => None,
                        body::Error::Rejected(cause) => Some(body::Failure::Capacity(cause)),
                        body::Error::Unavailable(cause) => Some(body::Failure::Reserve(cause)),
                    }
                }
            }
        };
        self.reason = None;
        match failure {
            Some(cause) => ctx.reject(conn::Failure::Write(cause)),
            None => ctx.close_after(),
        }
        ControlFlow::Break(())
    }

    pub fn poll<'s, 'w, const ACTIVATE: bool, const N: usize, ID, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, slab::Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        driver: &mut driver::Local<'d>,
        polling: bool,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Activity = A>,
        A: Activity<Key = Id<'s, 'd, ID>>,
    {
        let Some(exchange) = life.current(&self.session, ctx.id()) else {
            return ControlFlow::Break(());
        };
        let Some(key) = <A as Activity>::key(&self.active) else {
            return ControlFlow::Continue(());
        };
        let Some(member) = pool.entry(key) else {
            ctx.close_after();
            life.observe(life::Event::TaskCancelled(exchange));
            exchange.retire(life, life::Outcome::Cancelled);
            return ControlFlow::Break(());
        };
        D::poll_slot::<ACTIVATE>(
            member, self, quotas, life, clock, ctx, driver, polling, exchange,
        )
    }

    fn discard<'s, const N: usize, ID, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, slab::Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        exchange: Option<exchange::Id<conn::Id<'d, ID>, u64>>,
    ) where
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: Dispatch<'d, ID, W, L, Activity = A>,
        A: Activity<Key = Id<'s, 'd, ID>>,
    {
        let Some(key) = <A as Activity>::key(&self.active) else {
            return;
        };
        match pool.entry(key) {
            Some(member) => D::cancel_slot(member, &mut self.active, quotas, life, exchange),
            None => {
                self.active = Default::default();
                if let Some(exchange) = exchange {
                    life.observe(life::Event::TaskCancelled(exchange));
                    exchange.retire(life, life::Outcome::Cancelled);
                }
            }
        }
    }
}

impl<'s, 'd, ID: Identity, S> Response<'d, Option<Id<'s, 'd, ID>>, S> {
    pub fn cancel<const N: usize, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, slab::Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) where
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S>,
        D: Dispatch<'d, ID, W, L, Activity = Option<Id<'s, 'd, ID>>>,
    {
        let exchange = life.current(&self.session, id);
        self.discard::<N, ID, W, L, D>(pool, quotas, life, exchange);
    }
}

impl<'s, 'd, ID: Identity, B: Bound, K: Copy, S>
    Response<'d, Active<Id<'s, 'd, ID>, (egress::NonEmpty<payload::Frame<'d>, B>, K)>, S>
{
    pub fn cancel<const N: usize, W, L, D>(
        &mut self,
        pool: &mut Scope<'s, Pin<&mut Slab<'d, D::Task, N, ID, slab::Heap>>>,
        quotas: &mut D::Quotas,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) where
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag = K>,
        D: Dispatch<
                'd,
                ID,
                W,
                L,
                Activity = Active<Id<'s, 'd, ID>, (egress::NonEmpty<payload::Frame<'d>, B>, K)>,
            >,
        D::Mode: exec::Mode<Bound = B>,
    {
        let exchange = life.current(&self.session, id);
        self.active.cancel(life, &mut self.session, id);
        self.discard::<N, ID, W, L, D>(pool, quotas, life, exchange);
    }
}

impl<'d, A, S> Response<'d, A, S> {
    /// # Safety
    /// Child is the selected Future or completed Reply, according to FRESH.
    /// Member exclusively owns that phase; id and response are its disjoint fields.
    pub unsafe fn complete<
        'slot,
        'w,
        const ACTIVATE: bool,
        const FRESH: bool,
        const STREAM: bool,
        const Q: usize,
        ID,
        W,
        L,
        D,
        F,
        Reply,
        R,
        Case,
        Marker,
        Key,
        Member,
    >(
        &mut self,
        member: slab::raw::Anchored<'slot, D::Task, ID>,
        child: NonNull<()>,
        id: *const request::Id<'d>,
        response: *const Context,
        parent: NonNull<D::Task>,
        case: Case,
        stream: Marker,
        quota: [&mut u32; Q],
        life: &mut L,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        clock: &date::Clock,
        ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
        driver: &mut driver::Local<'d>,
        polling: bool,
    ) -> ControlFlow<()>
    where
        'd: 'w,
        ID: Identity,
        W: Spec + 'd,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, TransportTag: 'd>,
        D: Dispatch<'d, ID, W, L, Activity = A>,
        A: Activity,
        for<'mode> reserve::Capacity<HEADER_CAPACITY>:
            TryFrom<&'mode <D::Mode as exec::Mode>::Reserve<HEADER_CAPACITY>>,
        R: PolicyOf,
        F: Fiber<'d, Output = Reply>,
        Reply: dispatch::Response<'d, 'd, R>,
        Case: Install<'d, F, D::Task, Reply = Reply>,
        (slot::raw::Vacant<'slot, D::Task>, Marker):
            StreamSlot<Reply::Stream, Owner = Option<(Key, Member)>>,
    {
        const {
            assert!(Q <= 1);
        }
        let Response {
            active,
            session,
            reason: action,
            connection: connect,
        } = self;
        if !ACTIVATE && action.is_some() {
            return ControlFlow::Continue(());
        }
        let mut ready;
        let reply = if FRESH {
            if !polling {
                return ControlFlow::Break(());
            }
            if L::ENABLED && ctx.work().remaining() == 0 {
                ctx.control().wake_target().wake();
                return ControlFlow::Break(());
            }
            let selected = child.cast::<F>().as_ptr();
            let polled = {
                let mut cx = context::Context::new(ctx.control().wake_target(), ctx.work(), driver);
                let future = unsafe { Pin::new_unchecked(&mut *selected) };
                unsafe { context::raw::poll_budgeted(future, &mut cx) }
            };
            let Poll::Ready(value) = polled else {
                life.observe(life::Event::TaskPollPending(exchange));
                return ControlFlow::Break(());
            };
            ready = ManuallyDrop::new(value);
            unsafe {
                ptr::drop_in_place(selected);
            }
            unsafe { slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *ready).cast()).assume_init() }
        } else {
            if !polling && ctx.pending() == egress::Pending::Present {
                return ControlFlow::Break(());
            }
            unsafe {
                slot::raw::Vacant::new(&mut *child.cast::<MaybeUninit<Reply>>().as_ptr())
                    .assume_init()
            }
        };
        let mut out_slot = MaybeUninit::uninit();
        let native = 'admitted: {
            let cause = {
                match write::raw::Output::try_new(ctx, driver, &mut out_slot) {
                    Ok(native) => break 'admitted native,
                    Err(cause) => cause,
                }
            };
            let cause = match cause {
                error::Admission::Deferred(_) => {
                    if FRESH {
                        let (id, response) = unsafe { (*id, *response) };
                        let place = unsafe { slot::raw::Vacant::new(&mut *parent.as_ptr().cast()) };
                        drop(case.defer(place, reply, id, response).into_uninit());
                    } else {
                        drop(reply.into_uninit());
                    }
                    task_ready::<_, _, FRESH, 1>(life, exchange);
                    return ControlFlow::Break(());
                }
                error::Admission::Closed => None,
                error::Admission::Rejected(cause) => Some(Failure::Capacity(cause)),
            };
            drop(reply);
            unsafe {
                task_release([member], active, quota);
            }
            if let Some(cause) = cause {
                ctx.reject(conn::Failure::Write(cause));
            } else if matches!(*connect, Connection::Close) {
                ctx.close_after();
            }
            task_ready::<_, _, FRESH, 0>(life, exchange);
            exchange.retire(life, life::Outcome::Rejected);
            return ControlFlow::Break(());
        };
        let (id, response) = unsafe { (*id, *response) };
        let mark = native.written().into_usize();
        let date = match R::POLICY.date {
            Date::Include => Some(clock.load()),
            Date::Omit => None,
        };
        let response = response.with_connection(*connect);
        let mut capture = L::Response::default();
        let result = <Reply as dispatch::Response<'d, 'd, R>>::consume(
            reply.into_inner(),
            output::Encoder::<_, _, _, _, false> {
                native,
                date: Headers {
                    value: match &date {
                        Some(date) => Some(date.as_bytes()),
                        None => None,
                    },
                    server: R::POLICY.server,
                    response,
                },
                mode: output::Mode::new::<false>(R::POLICY.mode, response.coding(), &mut ()),
                id: Some(id),
                capture: &mut capture,
                stream: (
                    unsafe { slot::raw::Vacant::new(&mut *parent.as_ptr().cast()) },
                    stream,
                ),
            },
        );
        let result = if STREAM {
            unsafe {
                task_complete::<_, _, _, _, _, _, _, _, _, FRESH, 1, Q>(
                    result,
                    life,
                    session,
                    exchange,
                    &mut capture,
                    connect,
                    mark,
                    [member],
                    active,
                    quota,
                )
            }
        } else {
            unsafe {
                task_release([member], active, quota);
            }
            unsafe {
                task_complete::<
                    ID,
                    W,
                    D::Frame,
                    D::Mode,
                    L,
                    D::Task,
                    ID,
                    D::Activity,
                    (Key, Member),
                    FRESH,
                    0,
                    0,
                >(
                    result,
                    life,
                    session,
                    exchange,
                    &mut capture,
                    connect,
                    mark,
                    [],
                    active,
                    [],
                )
            }
        };
        if let Err(cause) = result {
            ctx.reject(conn::Failure::Write(cause));
            task_ready::<_, _, FRESH, 0>(life, exchange);
            exchange.retire(life, life::Outcome::Rejected);
        }
        ControlFlow::Break(())
    }
}
