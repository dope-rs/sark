use crate::{
    session::drive::{self, Active, Empty, Full},
    wire::{
        head::Connection,
        output::{self, Destination, Encoder, Headers, Written},
    },
};
use core::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    pin::Pin,
    ptr::{self, NonNull},
    task::Poll,
};
use dope::core::executor::task;
use dope::{
    core::driver::{self, route::Identity},
    manifold::network::{
        connection::egress::{self, exec, reserve},
        listener::conn::{
            self,
            write::{self, HEADER_CAPACITY, Output},
        },
        wire,
    },
    net::link::egress::data,
};
use o3::{
    buffer::{hold, write::Sink as _},
    depot::arena::slab,
    mem::slot,
};
use sark_core::body::{self, Release as _};
use sark_core::{
    life::{
        self, exchange,
        response::{Capture, Record},
        sequence,
    },
    manifold::Content,
};
use sark_http::payload::{fixed, response::dispatch};

#[repr(C)]
struct Pending<I, P> {
    tag: u8,
    key: I,
    value: MaybeUninit<P>,
}

/// # Safety
/// Active must be Task or Pending. Restore its tag and field ownership before
/// accessing the whole Active again.
pub unsafe fn pending<I, P>(active: &mut Active<I, P>) -> (&mut u8, &mut MaybeUninit<P>) {
    // SAFETY: repr(u8) fixes the tag and C-layout fields of both occupied variants.
    let value = unsafe { &mut *core::ptr::from_mut(active).cast::<Pending<I, P>>() };
    (&mut value.tag, &mut value.value)
}

#[repr(C)]
pub struct Value<T, V> {
    pub tag: T,
    pub value: V,
}

#[repr(C)]
pub struct Input<T, H, P, E, I, A, B, G, F> {
    pub tag: T,
    pub fields: H,
    pub response: P,
    pub exchange: E,
    pub id: I,
    pub account: A,
    pub body: B,
    pub ingress: G,
    pub frame: F,
}

type Schema<R, State> = <R as sark_core::manifold::Route<State>>::Request;

type StreamPool<'brand, 'store, 'd, Flat, Domain, const N: usize> =
    dope::core::executor::task::storage::scope::Scope<
        'brand,
        Pin<
            &'store mut dope::core::executor::task::storage::fixed::Slab<
                'd,
                Flat,
                N,
                Domain,
                slab::Heap,
            >,
        >,
    >;
type StreamAdmit<'pool, 'brand, 'd, Flat, Domain> =
    dope::core::executor::task::storage::fixed::direct::Admit<
        'pool,
        'brand,
        'd,
        Flat,
        Domain,
        slab::Heap,
    >;

// SAFETY: shared access cannot advance either cursor. The borrowed slice and
// exclusive Snapshot keep their exact visible bytes until the loan is consumed.
unsafe impl o3::buffer::raw::Source for &mut crate::input::Cursor<'_, '_> {}

/// # Safety
/// The original root is this selected product and may next be read only as Empty.
pub unsafe fn cancel_buffered<'d, Tag: Copy, H, C, P, B, G, F, K: Copy, L>(
    input: slot::Occupied<
        '_,
        Input<
            Tag,
            H,
            crate::wire::response::Context,
            sark_core::life::exchange::Id<K, u64>,
            (),
            (),
            body::Body<'d, C, (), (), P, <C as body::Buffer<'d>>::Parts, B>,
            G,
            F,
        >,
    >,
    empty: Tag,
    lifecycle: &mut L,
) where
    C: body::Buffer<'d>,
    P: body::admit::Phase<Storage<'d, C, (), ()> = <C as body::Buffer<'d>>::Storage<(), ()>>,
    B: body::admit::Extent,
    L: sark_core::life::sequence::Mode<K>,
{
    use body::{
        Body, Intake,
        credit::{Disposition, Evidence as _},
    };
    let exchange = input.exchange;
    let mut input = mem::ManuallyDrop::new(input.into_uninit());
    let selected = input.get_mut().as_mut_ptr();
    unsafe {
        ptr::addr_of_mut!((*selected).tag).write(empty);
    }
    {
        let mut event = lifecycle.body(exchange);
        let body: slot::Occupied<'_, Body<'d, C, (), (), P, <C as body::Buffer<'d>>::Parts, B>> = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).body).cast()).assume_init()
        };
        if <C as body::Buffer<'d>>::INTAKE == Intake::Scan {
            unsafe {
                ptr::drop_in_place(ptr::addr_of_mut!((*selected).fields));
            }
            drop(body);
        } else {
            let amount = Body::release_buffered(body);
            event.released(amount, Disposition::Discarded);
            unsafe {
                ptr::drop_in_place(ptr::addr_of_mut!((*selected).fields));
            }
        }
    }
    exchange.retire(lifecycle, sark_core::life::Outcome::Cancelled);
    unsafe {
        ptr::drop_in_place(ptr::addr_of_mut!((*selected).ingress));
        ptr::drop_in_place(ptr::addr_of_mut!((*selected).frame));
    }
}

/// # Safety
/// The original root is this selected product and may next be read only as Empty.
pub unsafe fn cancel_received<'d, Tag: Copy, H, C, P, B, G, F, K: Copy, L>(
    input: slot::Occupied<
        '_,
        Input<
            Tag,
            H,
            crate::wire::response::Context,
            sark_core::life::exchange::Id<K, u64>,
            sark_http::request::Id<'d>,
            body::credit::raw::Account,
            body::Body<'d, C, (), (), P, <C::Buffer as body::Buffer<'d>>::Credit, B>,
            G,
            F,
        >,
    >,
    empty: Tag,
    lifecycle: &mut L,
) where
    C: body::Codec<'d>,
    P: body::admit::Phase,
    B: body::admit::Extent,
    L: sark_core::life::sequence::Mode<K>,
{
    let exchange = input.exchange;
    let mut input = mem::ManuallyDrop::new(input.into_uninit());
    let selected = input.get_mut().as_mut_ptr();
    unsafe {
        ptr::addr_of_mut!((*selected).tag).write(empty);
    }
    unsafe { &mut *ptr::addr_of_mut!((*selected).account) }.scope(|ledger| {
        let event = lifecycle.body(exchange);
        let body = unsafe { &mut *ptr::addr_of_mut!((*selected).body) };
        let loan = unsafe { ledger.bind_mut(body).into_slot() };
        let release = body::Body::release(loan);
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).fields));
        }
        release.discard(event);
    });
    exchange.retire(lifecycle, sark_core::life::Outcome::Cancelled);
    unsafe {
        ptr::drop_in_place(ptr::addr_of_mut!((*selected).ingress));
        ptr::drop_in_place(ptr::addr_of_mut!((*selected).account));
        ptr::drop_in_place(ptr::addr_of_mut!((*selected).frame));
    }
}

/// # Safety
/// The original root is this selected product and may next be read only as Empty.
pub unsafe fn cancel_discarded<'d, Tag: Copy, H, P, B, F, K: Copy, L>(
    input: slot::Occupied<
        '_,
        Input<
            Tag,
            H,
            crate::wire::response::Context,
            sark_core::life::exchange::Id<K, u64>,
            sark_http::request::Id<'d>,
            (),
            body::Body<'d, (), (), (), P, (), B>,
            (),
            F,
        >,
    >,
    empty: Tag,
    lifecycle: &mut L,
) where
    P: body::admit::Phase,
    B: body::admit::Extent,
    L: sark_core::life::sequence::Mode<K>,
{
    use body::credit::Evidence as _;
    let exchange = input.exchange;
    let mut input = mem::ManuallyDrop::new(input.into_uninit());
    let selected = input.get_mut().as_mut_ptr();
    unsafe {
        ptr::addr_of_mut!((*selected).tag).write(empty);
    }
    {
        let mut event = lifecycle.body(exchange);
        let body: slot::Occupied<'_, body::Body<'d, (), (), (), P, (), B>> = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).body).cast()).assume_init()
        };
        drop(body);
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*selected).fields));
        }
        event.released(Default::default(), body::credit::Disposition::Discarded);
    }
    exchange.retire(lifecycle, sark_core::life::Outcome::Cancelled);
    unsafe {
        ptr::drop_in_place(ptr::addr_of_mut!((*selected).frame));
    }
}

unsafe fn route_line<'out, 'a, 'w, 'd: 'a + 'w, ID, W, L, D>(
    application: std::pin::Pin<&mut D>,
    source: crate::wire::recv::Buffer,
    consumed: usize,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut D::Request,
    turn: &mut drive::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    lifecycle: &mut L,
    clock: &crate::server::date::Clock,
    id: conn::Id<'d, ID>,
    native: Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, D::Frame>,
        L::TransportTag,
        D::Mode,
    >,
) -> ControlFlow<
    drive::Completion,
    Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, D::Frame>,
        L::TransportTag,
        D::Mode,
    >,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sark_core::life::sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: drive::Dispatch<'d, ID, W, L>,
{
    match sark_http::h1::head::line::Request::try_parse(source, D::METHODS) {
        Ok(ControlFlow::Continue(request)) => {
            input.consume_max(consumed);
            application.route_stored(
                request,
                input,
                unsafe { &mut *state },
                turn,
                lifecycle,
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
                    crate::wire::parsing::Rejection::Close(
                        sark_http::h1::codec::canned::BAD_REQUEST,
                    ),
                    native,
                    lifecycle,
                    id,
                )
            })
        }
    }
}

/// # Safety
/// State is the original Line variant with the supplied tag and Value layout.
pub unsafe fn resume_line<'out, 'a, 'w, 'd: 'a + 'w, Tag: Copy, ID, W, L, D>(
    application: std::pin::Pin<&mut D>,
    empty: Tag,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut D::Request,
    turn: &mut drive::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    lifecycle: &mut L,
    clock: &crate::server::date::Clock,
    id: conn::Id<'d, ID>,
    native: Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, D::Frame>,
        L::TransportTag,
        D::Mode,
    >,
) -> ControlFlow<
    drive::Completion,
    Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, D::Frame>,
        L::TransportTag,
        D::Mode,
    >,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sark_core::life::sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: drive::Dispatch<'d, ID, W, L>,
{
    let selected = state.cast::<Value<Tag, crate::wire::recv::Buffer>>();
    let Value { tag, value: source } = unsafe { &mut *selected };
    let reason = 'read: {
        let fragment = match crate::wire::head::fragment(source.as_ref(), input.as_ref()) {
            Ok(fragment) => fragment,
            Err(error) => break 'read error,
        };
        match crate::wire::head::extend(source, fragment) {
            Err(error) => error,
            Ok(false) => {
                return ControlFlow::Break(unsafe {
                    turn.pause_head(state, input, native, lifecycle, id)
                });
            }
            Ok(true) => {
                let consumed = fragment.len();
                *tag = empty;
                let source = unsafe { core::ptr::read(source) };
                return unsafe {
                    route_line(
                        application,
                        source,
                        consumed,
                        input,
                        state,
                        turn,
                        lifecycle,
                        clock,
                        id,
                        native,
                    )
                };
            }
        }
    };
    *tag = empty;
    unsafe {
        core::ptr::drop_in_place(source);
    }
    ControlFlow::Break(unsafe { turn.reject_line(state, input, reason, native, lifecycle, id) })
}

/// # Safety
/// State is the original Prefix variant with this tag and Value layout.
pub unsafe fn resume_prefix<'out, 'a, 'w, 'd: 'a + 'w, Tag: Copy, ID, W, L, D>(
    application: std::pin::Pin<&mut D>,
    empty: Tag,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut D::Request,
    turn: &mut drive::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    lifecycle: &mut L,
    clock: &crate::server::date::Clock,
    id: conn::Id<'d, ID>,
    native: Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, D::Frame>,
        L::TransportTag,
        D::Mode,
    >,
) -> ControlFlow<
    drive::Completion,
    Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, D::Frame>,
        L::TransportTag,
        D::Mode,
    >,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sark_core::life::sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: drive::Dispatch<'d, ID, W, L>,
{
    use crate::wire::{Failure, InputError, parsing::Rejection};
    let selected = state.cast::<Value<Tag, sark_http::preface::Prefix>>();
    let Value { tag, value: prefix } = unsafe { &mut *selected };
    let bytes = prefix.as_ref();
    let reason = 'read: {
        if sark_http::h1::head::line::try_partial(bytes).is_err() {
            break 'read Rejection::Close(sark_http::h1::codec::canned::BAD_REQUEST);
        }
        let fragment = match crate::wire::head::fragment(bytes, input.as_ref()) {
            Ok(fragment) => fragment,
            Err(error) => break 'read error,
        };
        let capacity = core::num::NonZero::new(bytes.len() + fragment.len())
            .unwrap_or(core::num::NonZero::<usize>::MIN);
        let mut source = match crate::wire::recv::Buffer::try_copy(bytes, capacity) {
            Ok(source) => source,
            Err(error) => {
                break 'read Rejection::Failed(Failure::Input(InputError::Storage(error)));
            }
        };
        match crate::wire::head::extend(&mut source, fragment) {
            Err(error) => {
                drop(source);
                error
            }
            Ok(done) => {
                let consumed = fragment.len();
                *tag = empty;
                unsafe {
                    core::ptr::drop_in_place(prefix);
                }
                if done {
                    return unsafe {
                        route_line(
                            application,
                            source,
                            consumed,
                            input,
                            state,
                            turn,
                            lifecycle,
                            clock,
                            id,
                            native,
                        )
                    };
                }
                drive::Request::pending_line(unsafe { &mut *state }, source);
                return ControlFlow::Break(unsafe {
                    turn.pause_head(state, input, native, lifecycle, id)
                });
            }
        }
    };
    *tag = empty;
    unsafe {
        core::ptr::drop_in_place(prefix);
    }
    ControlFlow::Break(unsafe { turn.reject_line(state, input, reason, native, lifecycle, id) })
}

type Codec<R, State> = <Schema<R, State> as sark_core::route::Schema>::Body;
type BufferedInput<'d, Tag, Q, K, B, Frame> = Input<
    Tag, <<Q as sark_core::route::Schema>::Head as sark_core::request::raw::Projection<Q>>
        ::Data<o3::buffer::storage::Shared>,
    crate::wire::response::Context, sark_core::life::exchange::Id<K, u64>, (), (),
    body::Body::<'d,<Q as sark_core::route::Schema>::Body,(),(),body::admit::Open,<<Q as sark_core::route::Schema>::Body as body::Buffer<'d>>::Parts,B>,
    <<<Q as sark_core::route::Schema>::Body as body::Codec<'d>>::Buffer
        as body::Buffer<'d>>::Ingress,
    Frame,
>;

pub trait Reserve<const Q: usize> {
    type Permit;
    type Error: Into<crate::wire::parsing::Rejection<'static>>;

    fn reserve(self, quota: &[&mut u32; Q]) -> Result<Self::Permit, Self::Error>;
}

impl Reserve<0> for () {
    type Permit = ();
    type Error = core::convert::Infallible;

    fn reserve(self, _: &[&mut u32; 0]) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl<'pool, 'brand, 'store, 'd, const Q: usize, const N: usize, Flat, Domain> Reserve<Q>
    for &'pool mut dope::core::executor::task::storage::scope::Scope<
        'brand,
        std::pin::Pin<
            &'store mut dope::core::executor::task::storage::fixed::Slab<
                'd,
                Flat,
                N,
                Domain,
                o3::depot::arena::slab::Heap,
            >,
        >,
    >
{
    type Permit = dope::core::executor::task::storage::fixed::direct::Admit<
        'pool,
        'brand,
        'd,
        Flat,
        Domain,
        o3::depot::arena::slab::Heap,
    >;
    type Error = sark_http::payload::fixed::Body<'static>;

    fn reserve(self, quota: &[&mut u32; Q]) -> Result<Self::Permit, Self::Error> {
        const {
            assert!(Q <= 1);
        }
        for credit in quota {
            if **credit == 0 {
                return Err(sark_http::h1::codec::canned::SERVICE_UNAVAILABLE);
            }
        }
        self.admit()
            .ok_or(sark_http::h1::codec::canned::SERVICE_UNAVAILABLE)
    }
}

type QueryInput<Q, S> =
    <<Q as sark_core::route::Schema>::Query as sark_core::route::field::query::Fields<Q>>::Input<
        sark_http::h1::head::line::Request<S>,
        sark_http::h1::head::line::Parts,
    >;
type HeadData<Q, O> =
    <<Q as sark_core::route::Schema>::Head as sark_core::request::raw::Projection<Q>>::Data<O>;

mod sealed {
    pub trait Origin<const FRESH: bool, Q, H, Line> {}
    impl<'input, 'cursor: 'input, 'fresh: 'input, Q, H, Line> Origin<true, Q, H, Line>
        for sark_http::h1::head::line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>
    where
        Q: sark_core::route::Schema,
        H: crate::wire::head::Storage<Q, Line>,
    {
    }
    impl<'input, 'cursor: 'input, 'fresh: 'input, Q, H, Line, S> Origin<false, Q, H, Line>
        for (S, &'input mut crate::Cursor<'cursor, 'fresh>)
    where
        Q: sark_core::route::Schema,
        H: crate::wire::head::Storage<Q, Line, Source = S>,
        S: core::borrow::Borrow<sark_http::h1::head::line::Parts>,
    {
    }
    pub trait Finish<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'env,
        'd,
        const FRESH: bool,
        const POLLED: bool,
        const REPEAT: bool,
        const QUOTA: usize,
        const FAMILY: usize,
        const CONNECT: bool,
        const OP: usize,
        D,
        ID,
        W,
        L,
        O,
        V,
        Date,
        Zip,
        A,
    >: Sized
    where
        ID: super::Identity,
        W: super::wire::Spec + 'd,
        L: sark_core::life::sequence::Mode<super::conn::Id<'d, ID>, TransportTag: 'd>,
        D: super::Head<'env, 'd, ID, W, L, OP>,
        O: super::Origin<'input, 'cursor, 'fresh, FRESH, D::Schema, D::Storage, D::Line>,
    {
        /// # Safety
        /// These are the original locals. Their parent destructors are inactive.
        /// Input and Turn are the issuing owners. Before consuming value and source,
        /// only Turn's disjoint output fields may be borrowed; whole-owner loans resume afterward.
        unsafe fn finish<'view, 'turn, Value: core::borrow::BorrowMut<V>>(
            self,
            source: o3::mem::slot::Occupied<'_, O::Complete<'view>>,
            value: Value,
            input: *mut crate::Cursor<'cursor, 'fresh>,
            wire: D::Wire,
            state: *mut D::Request,
            turn: *mut super::drive::Turn<
                'turn,
                'd,
                D::Activity,
                L::Session,
                D::Switch,
                L::Response,
            >,
            lifecycle: &mut L,
            id: super::conn::Id<'d, ID>,
            exchange: sark_core::life::exchange::Id<super::conn::Id<'d, ID>, u64>,
            response: crate::wire::response::Context,
            application: &'env D::State,
            date: Date,
            gzip: Zip,
            quota: [&mut u32; QUOTA],
            destination: A,
            consumed: usize,
            discard: usize,
        ) -> core::ops::ControlFlow<super::drive::Completion, Self>;
    }
}

pub trait Origin<'input, 'cursor: 'input, 'fresh: 'input, const FRESH: bool, Q, H, Line>:
    sealed::Origin<FRESH, Q, H, Line> + Sized
where
    Q: sark_core::route::Schema,
    H: crate::wire::head::Storage<Q, Line>,
{
    type Wire: o3::buffer::raw::Source;
    type Head: core::borrow::Borrow<sark_http::h1::head::line::Parts>;
    type Source;
    type Backing<'loan>: sark_http::request::Source;
    type Complete<'loan>: core::borrow::Borrow<
            <H as sark_core::request::raw::Projection<Q>>::Data<Self::Backing<'loan>>,
        >;
    type Kept;
    type Rejected;

    fn head(&self) -> &Self::Head;
    fn source(&self) -> &Self::Source;
    fn input(&self) -> crate::View<'_>;
    fn into_parts(self) -> (&'input mut crate::Cursor<'cursor, 'fresh>, Self::Source);
    fn loan<'loan>(
        source: &'loan Self::Source,
        input: crate::View<'loan>,
    ) -> <H as crate::wire::head::Storage<Q, Line>>::Loan<'loan>;

    /// # Safety
    /// The fields and layout describe this completed, unchanged head prefix.
    unsafe fn complete<'loan>(
        source: Self::Source,
        input: crate::View<'loan>,
        end: core::num::NonZero<u32>,
        layout: sark_http::request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<Self::Complete<'loan>, o3::mem::Rejected<Self::Rejected, crate::wire::Failure>>;

    fn release<'loan>(complete: Self::Complete<'loan>) -> Self::Kept;
}

impl<'input, 'cursor: 'input, 'fresh: 'input, Q, H, Line>
    Origin<'input, 'cursor, 'fresh, true, Q, H, Line>
    for sark_http::h1::head::line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>
where
    Q: sark_core::route::Schema,
    H: crate::wire::head::Storage<Q, Line>,
{
    type Wire = &'input mut crate::Cursor<'cursor, 'fresh>;
    type Head = Self;
    type Source = ();
    type Backing<'loan> = &'loan [u8];
    type Complete<'loan> = <H as sark_core::request::raw::Projection<Q>>::Data<&'loan [u8]>;
    type Kept = ();
    type Rejected = ();

    fn head(&self) -> &Self {
        self
    }
    fn source(&self) -> &() {
        &()
    }
    fn input(&self) -> crate::View<'_> {
        self.owner().view()
    }
    fn into_parts(self) -> (&'input mut crate::Cursor<'cursor, 'fresh>, ()) {
        (self.into_source(), ())
    }
    fn loan<'loan>(
        _: &'loan (),
        input: crate::View<'loan>,
    ) -> <H as crate::wire::head::Storage<Q, Line>>::Loan<'loan> {
        <H as crate::wire::head::Storage<Q, Line>>::fresh(input)
    }

    unsafe fn complete<'loan>(
        _: (),
        input: crate::View<'loan>,
        end: core::num::NonZero<u32>,
        layout: sark_http::request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<Self::Complete<'loan>, o3::mem::Rejected<(), crate::wire::Failure>> {
        unsafe {
            <H as crate::wire::head::Storage<Q, Line>>::borrowed(
                <H as crate::wire::head::Storage<Q, Line>>::fresh(input),
                end,
                layout,
                params,
                fields,
            )
        }
        .map_err(|error| o3::mem::Rejected::new((), error))
    }

    fn release<'loan>(complete: Self::Complete<'loan>) {
        drop(complete);
    }
}

impl<'input, 'cursor: 'input, 'fresh: 'input, Q, H, Line, S>
    Origin<'input, 'cursor, 'fresh, false, Q, H, Line>
    for (S, &'input mut crate::Cursor<'cursor, 'fresh>)
where
    Q: sark_core::route::Schema,
    H: crate::wire::head::Storage<Q, Line, Source = S>,
    S: core::borrow::Borrow<sark_http::h1::head::line::Parts>,
{
    type Wire = crate::wire::recv::Buffer;
    type Head = S;
    type Source = S;
    type Backing<'loan> = o3::buffer::storage::Shared;
    type Complete<'loan> = <H as crate::wire::head::Storage<Q, Line>>::Complete;
    type Kept = <H as crate::wire::head::Storage<Q, Line>>::Complete;
    type Rejected = <H as crate::wire::head::Storage<Q, Line>>::Owner;

    fn head(&self) -> &S {
        &self.0
    }
    fn source(&self) -> &S {
        &self.0
    }
    fn input(&self) -> crate::View<'_> {
        self.1.view()
    }
    fn into_parts(self) -> (&'input mut crate::Cursor<'cursor, 'fresh>, S) {
        (self.1, self.0)
    }
    fn loan<'loan>(
        source: &'loan S,
        _: crate::View<'loan>,
    ) -> <H as crate::wire::head::Storage<Q, Line>>::Loan<'loan> {
        <H as crate::wire::head::Storage<Q, Line>>::loan(source)
    }

    unsafe fn complete<'loan>(
        source: S,
        _: crate::View<'loan>,
        end: core::num::NonZero<u32>,
        layout: sark_http::request::Layout,
        params: Q::RawParams,
        fields: Q::RawHeaders,
    ) -> Result<Self::Complete<'loan>, o3::mem::Rejected<Self::Rejected, crate::wire::Failure>>
    {
        unsafe {
            <H as crate::wire::head::Storage<Q, Line>>::complete(
                source, end, layout, params, fields,
            )
        }
    }

    fn release<'loan>(complete: Self::Complete<'loan>) -> Self::Kept {
        complete
    }
}

pub trait Check<'d, State, G: sark_core::route::guard::Guard<State>, Method> {
    const ACTIVE: bool;

    fn check<'req>(
        &'req self,
        method: Method,
        application: &'req State,
    ) -> ControlFlow<G::Reply<'req, 'd, ()>, ()>
    where
        'd: 'req,
        State: 'req,
        Method: 'req;
}

impl<'d, Source, State> Check<'d, State, (), ()> for Source {
    const ACTIVE: bool = false;

    fn check<'req>(&'req self, _: (), _: &'req State) -> ControlFlow<core::convert::Infallible, ()>
    where
        'd: 'req,
        State: 'req,
    {
        ControlFlow::Continue(())
    }
}

impl<'d, 'method, S, P, State, G> Check<'d, State, G, &'method sark_http::method::Method>
    for sark_http::h1::head::line::Request<S, P>
where
    S: o3::buffer::raw::Source,
    P: core::borrow::Borrow<sark_http::h1::head::line::Parts>,
    G: sark_core::route::guard::Guard<State>,
{
    const ACTIVE: bool = true;

    fn check<'req>(
        &'req self,
        method: &'method sark_http::method::Method,
        application: &'req State,
    ) -> ControlFlow<G::Reply<'req, 'd, ()>, ()>
    where
        'd: 'req,
        State: 'req,
        'method: 'req,
    {
        let form = match self.plan().form() {
            sark_http::h1::target::Form::Origin | sark_http::h1::target::Form::Absolute => {
                sark_http::request::Form::Path
            }
            sark_http::h1::target::Form::Authority => sark_http::request::Form::Authority,
            sark_http::h1::target::Form::Asterisk => sark_http::request::Form::Asterisk,
        };
        G::check::<()>(
            sark_core::route::guard::Head::from_parts(method, form, self.path(), self.authority()),
            application,
        )
    }
}

unsafe fn finish_guard<'out, 'a, 'w, 'd: 'a + 'w, Root, Activity, Switch, ID, W, F, M, L, Source>(
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    consumed: usize,
    source: Source,
    written: crate::wire::output::Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
        Full<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
        (Infallible, Infallible),
    >,
) -> drive::Completion
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    use crate::wire::output::Written;
    let exchange = lifecycle.open(turn.session, id);
    lifecycle.observe(life::Event::HeadAdmitted(exchange));
    match written {
        Written::Inline(native) => {
            drive::commit_inline(lifecycle, turn.session, exchange, &mut turn.capture);
            unsafe {
                guard_empty::<0, Root, Activity, Switch, ID, W, F, M, L, Source>(
                    state,
                    turn,
                    input,
                    lifecycle,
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
            drive::commit_fixed(lifecycle, turn.session, exchange, &mut turn.capture, &body);
            unsafe {
                guard_empty::<1, Root, Activity, Switch, ID, W, F, M, L, Source>(
                    state,
                    turn,
                    input,
                    lifecycle,
                    id,
                    exchange,
                    consumed,
                    source,
                    native,
                    [body],
                )
            }
        }
        Written::External(native) => match Capture::<dispatch::Sync>::record(&mut turn.capture) {
            None => unsafe {
                guard_external(
                    state, turn, input, lifecycle, id, exchange, consumed, source, native,
                )
            },
            Some(record) => {
                let fact = core::mem::take(record);
                drive::copied(lifecycle, exchange, fact);
                let (native, charge) = Output::measure_observed(native);
                let linked = match fact {
                    Record::Linked => charge,
                    Record::Copied(_) | Record::None => Default::default(),
                };
                lifecycle.commit_link(
                    turn.session,
                    exchange,
                    native.charge().bytes().get(),
                    charge,
                    linked,
                );
                unsafe {
                    guard_external(
                        state, turn, input, lifecycle, id, exchange, consumed, source, native,
                    )
                }
            }
        },
        Written::Stream(_, (never, _)) => match never {},
        Written::Rejected(mut native, error) => {
            exchange.retire(lifecycle, life::Outcome::Rejected);
            lifecycle.diagnostic(&error);
            *turn.deferred_action = Some(error.body());
            drop(source);
            native.get_mut().truncate(turn.checkpoint);
            turn.capture = Default::default();
            unsafe { turn.idle(state, input, native, lifecycle, id) }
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
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    consumed: usize,
    source: Source,
    mut native: Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, F>,
        L::TransportTag,
        M,
    >,
    body: [fixed::Body<'d>; N],
) -> drive::Completion
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    const {
        assert!(N <= 1);
    }
    exchange.retire(lifecycle, life::Outcome::Rejected);
    if let Err(error) = input.advance(consumed) {
        turn.ranges.clear();
        let error = crate::wire::Failure::Input(error);
        lifecycle.diagnostic(&error);
        *turn.deferred_action = Some(error.body());
        drop(source);
        native.get_mut().truncate(turn.checkpoint);
        turn.capture = Default::default();
        return unsafe { turn.idle(state, input, native, lifecycle, id) };
    }
    turn.ranges.clear();
    turn.connection = Connection::Close;
    drop(source);
    turn.capture = Default::default();
    if N == 1
        && o3::buffer::write::Sink::write_slice(&mut native.get_mut().header(), body[0].as_slice())
            .is_err()
    {
        return turn.complete(input, Output::stage(native, body[0]), lifecycle, id);
    }
    unsafe { turn.idle(state, input, native, lifecycle, id) }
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
    Z,
>(
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    consumed: usize,
    source: Source,
    native: Full<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, F>,
        L::TransportTag,
        M,
        Z,
    >,
) -> drive::Completion
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Z: write::Measurement + Copy,
{
    exchange.retire(lifecycle, life::Outcome::Rejected);
    if let Err(error) = input.advance(consumed) {
        turn.ranges.clear();
        let error = crate::wire::Failure::Input(error);
        lifecycle.diagnostic(&error);
        *turn.deferred_action = Some(error.body());
        drop(source);
        let mut native = Output::clear(native);
        native.get_mut().truncate(turn.checkpoint);
        turn.capture = Default::default();
        return unsafe { turn.idle(state, input, native, lifecycle, id) };
    }
    turn.ranges.clear();
    turn.connection = Connection::Close;
    drop(source);
    turn.capture = Default::default();
    turn.complete(input, native, lifecycle, id)
}

pub unsafe fn reject_head<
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
    S,
    E,
    A,
>(
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    source: S,
    error: sark_http::h1::head::Error<E, A>,
    mut native: Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, F>,
        L::TransportTag,
        M,
    >,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: sark_core::life::sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    crate::wire::Failure: From<A>,
{
    use crate::wire::{Failure, InputError, parsing::Rejection};
    use sark_http::h1::{codec::canned, head::Error};
    let exchange = lifecycle.open(turn.session, id);
    let reason = match error {
        Error::Storage(cause) => Rejection::Failed(Failure::Input(InputError::Storage(cause))),
        Error::Admission(cause) => Rejection::Failed(cause.into()),
        Error::UnsupportedTransferEncoding => Rejection::Close(canned::NOT_IMPLEMENTED),
        _ => Rejection::Close(canned::BAD_REQUEST),
    };
    drive::reject::<_, _, true>(lifecycle, exchange, reason, turn.deferred_action);
    drop(source);
    native.get_mut().truncate(turn.checkpoint);
    turn.capture = Default::default();
    ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) })
}

/// # Safety
/// State is empty and admits Value<Tag, Header<Storage's exact fields>> at its base.
unsafe fn read_fresh_head<const NEGOTIATE: bool, Tag: Copy, Root, Q, H, Line, A>(
    state: &mut Root,
    head_tag: Tag,
    line: &sark_http::h1::head::line::Request<&[u8], &sark_http::h1::head::line::Parts>,
    input: crate::View<'_>,
    fields: &mut Q::RawHeaders,
    admission: &mut A,
    canonical: &mut sark_http::h1::head::request::Fields,
    flags: &mut sark_http::field::head::Flags,
    params: Q::RawParams,
    method: sark_http::payload::response::Method,
) -> Result<Option<sark_http::h1::field::End>, sark_http::h1::head::Error<Q::Error, A::Error>>
where
    Q: sark_core::route::Schema,
    H: crate::wire::head::Storage<Q, Line>,
    A: sark_http::h1::head::Admission + Copy,
{
    use core::{num::NonZero, ptr};
    use sark_http::h1::{field, head::Error};
    let mut cursor = field::Cursor::after(line, 128).map_err(Error::Syntax)?;
    let end = field::read::<Q, A, NEGOTIATE>(
        fields,
        admission,
        canonical,
        flags,
        &mut cursor,
        input.as_slice(),
        line.version(),
    )?;
    if end.is_some() {
        return Ok(end);
    }
    let capacity = match NonZero::new(input.as_slice().len()) {
        Some(capacity) => capacity,
        None => NonZero::<usize>::MIN,
    };
    let source = <H as crate::wire::head::Storage<Q, Line>>::capture(line, capacity)
        .map_err(Into::<o3::buffer::storage::AllocError>::into)?;
    let mut token = <<H as crate::wire::head::Storage<Q, Line>>::Token as Default>::default();
    if let Err(error) = <H as crate::wire::head::Storage<Q, Line>>::pending::<A::Error>(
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
        crate::wire::head::Header<
            <H as crate::wire::head::Storage<Q, Line>>::Source,
            <H as crate::wire::head::Storage<Q, Line>>::Token,
            Q::RawHeaders,
            A,
            Q::RawParams,
            sark_http::field::head::Flags,
        >,
    >>();
    unsafe {
        ptr::addr_of_mut!((*selected).value).write(crate::wire::head::Header {
            source,
            token,
            raw: *fields,
            admission: *admission,
            canonical: *canonical,
            flags: *flags,
            cursor,
            params,
            method,
        });
        ptr::addr_of_mut!((*selected).tag).write(head_tag);
    }
    Ok(None)
}

/// # Safety
/// The selected layout owns exactly the fields initialized and released by this operation.
pub unsafe trait Buffering<'d, Q: sark_core::route::Schema>: Sized {
    type Codec: body::Codec<'d>;
    type Fields;
    type Id: Copy;
    type Account;
    type Parts: Default;
    type Work<Tag: Copy>: Copy;

    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: o3::mem::slot::Occupied<
            'root,
            <<Self::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Ingress,
        >,
        head: <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
            o3::buffer::storage::Shared,
        >,
        scan: <<Self::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Scan,
        track: body::admit::Track<body::admit::Open, B>,
        response: crate::wire::response::Context,
        exchange: sark_core::life::exchange::Id<K, u64>,
        id: Self::Id,
        frame: Frame,
        empty: Tag,
        input_tag: Tag,
        work_tag: Self::Work<Tag>,
        event: E,
    ) -> Result<(), crate::wire::parsing::Rejection<'d>>
    where
        B: body::admit::Extent,
        E: body::credit::Evidence;
}

type BufferedSlot<'d, Q, P, Tag, K, B, Frame> = Input<
    Tag,
    <P as Buffering<'d, Q>>::Fields,
    crate::wire::response::Context,
    sark_core::life::exchange::Id<K, u64>,
    <P as Buffering<'d, Q>>::Id,
    <P as Buffering<'d, Q>>::Account,
    body::Body<
        'd,
        <P as Buffering<'d, Q>>::Codec,
        (),
        (),
        body::admit::Open,
        <P as Buffering<'d, Q>>::Parts,
        B,
    >,
    <<<P as Buffering<'d, Q>>::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Ingress,
    Frame,
>;

unsafe impl<'d, Q, T, IKey> Buffering<'d, Q>
    for Input<
        T,
        <Q::Head as sark_core::request::raw::Projection<Q>>::Data<o3::buffer::storage::Shared>,
        crate::wire::response::Context,
        sark_core::life::exchange::Id<IKey, u64>,
        (),
        (),
        body::Body<'d, Q::Body, (), (), body::admit::Open, <Q::Body as body::Buffer<'d>>::Parts>,
        <Q::Body as body::Buffer<'d>>::Ingress,
        (),
    >
where
    Q: sark_core::route::Schema,
{
    type Codec = Q::Body;
    type Fields =
        <Q::Head as sark_core::request::raw::Projection<Q>>::Data<o3::buffer::storage::Shared>;
    type Id = ();
    type Account = ();
    type Parts = <Q::Body as body::Buffer<'d>>::Parts;
    type Work<Tag: Copy> = ();

    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: o3::mem::slot::Occupied<
            'root,
            <<Self::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Ingress,
        >,
        head: <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
            o3::buffer::storage::Shared,
        >,
        scan: <<Self::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Scan,
        track: body::admit::Track<body::admit::Open, B>,
        response: crate::wire::response::Context,
        exchange: sark_core::life::exchange::Id<K, u64>,
        _id: Self::Id,
        frame: Frame,
        empty: Tag,
        input_tag: Tag,
        _work_tag: Self::Work<Tag>,
        event: E,
    ) -> Result<(), crate::wire::parsing::Rejection<'d>>
    where
        B: body::admit::Extent,
        E: body::credit::Evidence,
    {
        use crate::wire::parsing::Rejection;
        use core::ptr;
        let fields = head;
        let mut event = event;
        use body::{self, Intake};
        let output = unsafe {
            o3::mem::slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).body).cast())
        };
        let receiver =
            match body::Body::<'d, Self::Codec, (), (), body::admit::Open, Self::Parts, B>::start(
                output,
                (),
                scan,
                track,
            ) {
                Ok(receiver) => receiver,
                Err(never) => match never {},
            };
        drop(receiver.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).fields).write(fields);
            ptr::addr_of_mut!((*selected).response).write(response);
            ptr::addr_of_mut!((*selected).exchange).write(exchange);
            ptr::addr_of_mut!((*selected).id).write(());
            ptr::addr_of_mut!((*selected).account).write(());
            ptr::addr_of_mut!((*selected).frame).write(frame);
        }
        drop(pages.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).tag).write(input_tag);
        }
        let Input {
            tag,
            fields,
            body,
            ingress,
            ..
        } = unsafe { &mut *selected };
        if <Q::Body as body::Buffer<'d>>::INTAKE == Intake::Retain {
            if let Err(error) =
                body::ingress::Ingress::<'d, Q::Body>::append_to(ingress, body, &mut event)
            {
                let failure = match error {
                    body::PushError::Body(error) => crate::wire::Failure::Admission(error),
                    body::PushError::Codec(rejected) => {
                        let (source, error) = rejected.into_parts();
                        drop(source);
                        crate::wire::Failure::Assembly(error)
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
        Q::Fields,
        crate::wire::response::Context,
        sark_core::life::exchange::Id<IKey, u64>,
        sark_http::request::Id<'d>,
        body::credit::raw::Account,
        body::Body<'d, Q::Codec>,
        <<Q::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Ingress,
        (),
    >
where
    Q: sark_core::route::Own<'d>,
{
    type Codec = Q::Codec;
    type Fields = Q::Fields;
    type Id = sark_http::request::Id<'d>;
    type Account = body::credit::raw::Account;
    type Parts = <<Q::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Credit;
    type Work<Tag: Copy> = Tag;

    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: o3::mem::slot::Occupied<
            'root,
            <<Self::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Ingress,
        >,
        head: <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
            o3::buffer::storage::Shared,
        >,
        scan: <<Self::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Scan,
        track: body::admit::Track<body::admit::Open, B>,
        response: crate::wire::response::Context,
        exchange: sark_core::life::exchange::Id<K, u64>,
        id: Self::Id,
        frame: Frame,
        empty: Tag,
        input_tag: Tag,
        work_tag: Self::Work<Tag>,
        event: E,
    ) -> Result<(), crate::wire::parsing::Rejection<'d>>
    where
        B: body::admit::Extent,
        E: body::credit::Evidence,
    {
        use crate::wire::{Failure, parsing::Rejection};
        use body::{self, Codec as _};
        use core::{ptr, task::Poll};
        let fields = Q::fields(head, id)
            .map_err(|error| Rejection::Close(Failure::Route(Q::reject(error)).body()))?;
        let output = unsafe {
            o3::mem::slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).body).cast())
        };
        let receiver =
            match body::Body::<'d, Self::Codec, (), (), body::admit::Open, Self::Parts, B>::start(
                output,
                <Q::Codec>::context(id),
                scan,
                track,
            ) {
                Ok(receiver) => receiver,
                Err(error) => {
                    let reason = Failure::Route(<Q::Codec>::reject_init(&error)).body();
                    drop(error);
                    drop(fields);
                    return Err(Rejection::Close(reason));
                }
            };
        drop(receiver.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).fields).write(fields);
            ptr::addr_of_mut!((*selected).response).write(response);
            ptr::addr_of_mut!((*selected).exchange).write(exchange);
            ptr::addr_of_mut!((*selected).id).write(id);
            ptr::addr_of_mut!((*selected).account).write(body::credit::raw::Account::new());
            ptr::addr_of_mut!((*selected).frame).write(frame);
        }
        drop(pages.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).tag).write(input_tag);
        }
        let Input {
            tag,
            fields,
            body,
            account,
            ingress,
            ..
        } = unsafe { &mut *selected };
        account.scope(|mut ledger| {
            let mut event = event;
            let limits =
                body::credit::Limits::new(body.max_body(), body::DEFAULT_MAX_REQUEST_CHUNKS);
            let mut loan = unsafe { ledger.bind_mut(&mut *body) };
            let reason =
                match body::ingress::Ingress::<'d, <Q::Codec as body::Codec<'d>>::Buffer>::push_to(
                    ingress,
                    &mut loan,
                    &mut ledger,
                    &mut event,
                    limits,
                    limits,
                ) {
                    Err(body::PushError::Body(error)) => Failure::task_body(error),
                    Err(body::PushError::Codec(rejected)) => {
                        let (owner, error) = rejected.into_parts();
                        drop(owner);
                        Failure::Route(<Q::Codec>::reject_push(&error)).body()
                    }
                    Ok(()) => {
                        if BUILD {
                            let loan = unsafe { ledger.bind_mut(&mut *body) };
                            match body::Body::step_open(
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
                                Poll::Ready(Err(error)) => {
                                    Failure::Route(<Q::Codec>::reject(&error)).body()
                                }
                            }
                        } else {
                            return Ok(());
                        }
                    }
                };
            *tag = empty;
            let loan = unsafe { ledger.bind_mut(&mut *body).into_slot() };
            let release = body::Body::release(loan);
            unsafe {
                ptr::drop_in_place(fields);
            }
            let reason = match release.try_abandon(&mut ledger, event) {
                Ok(()) => reason,
                Err(error) => Failure::task_credit(error),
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
        Q::Fields,
        crate::wire::response::Context,
        sark_core::life::exchange::Id<IKey, u64>,
        sark_http::request::Id<'d>,
        (),
        body::Body<'d, ()>,
        (),
        (),
    >
where
    Q: sark_core::route::Own<'d, Codec = ()>,
{
    type Codec = ();
    type Fields = Q::Fields;
    type Id = sark_http::request::Id<'d>;
    type Account = ();
    type Parts = ();
    type Work<Tag: Copy> = ();

    unsafe fn initialize<'root, const BUILD: bool, Tag: Copy, B, Frame, K: Copy, E>(
        selected: *mut BufferedSlot<'d, Q, Self, Tag, K, B, Frame>,
        pages: o3::mem::slot::Occupied<
            'root,
            <<Self::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Ingress,
        >,
        head: <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
            o3::buffer::storage::Shared,
        >,
        scan: <<Self::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Scan,
        track: body::admit::Track<body::admit::Open, B>,
        response: crate::wire::response::Context,
        exchange: sark_core::life::exchange::Id<K, u64>,
        id: Self::Id,
        frame: Frame,
        _empty: Tag,
        input_tag: Tag,
        _work_tag: Self::Work<Tag>,
        event: E,
    ) -> Result<(), crate::wire::parsing::Rejection<'d>>
    where
        B: body::admit::Extent,
        E: body::credit::Evidence,
    {
        use crate::wire::{Failure, parsing::Rejection};
        use core::ptr;
        let fields = Q::fields(head, id)
            .map_err(|error| Rejection::Close(Failure::Route(Q::reject(error)).body()))?;
        let output = unsafe {
            o3::mem::slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).body).cast())
        };
        let receiver =
            match body::Body::<'d, Self::Codec, (), (), body::admit::Open, Self::Parts, B>::start(
                output,
                (),
                scan,
                track,
            ) {
                Ok(receiver) => receiver,
                Err(never) => match never {},
            };
        drop(receiver.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).fields).write(fields);
            ptr::addr_of_mut!((*selected).response).write(response);
            ptr::addr_of_mut!((*selected).exchange).write(exchange);
            ptr::addr_of_mut!((*selected).id).write(id);
            ptr::addr_of_mut!((*selected).account).write(());
            ptr::addr_of_mut!((*selected).frame).write(frame);
        }
        drop(pages.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*selected).tag).write(input_tag);
        }
        drop(event);
        Ok(())
    }
}

/// # Safety
/// The empty route root has the supplied Fixed/Chunked layouts and tags.
/// Its ranges and state are the original disjoint fields; head facts retain their issuer.
unsafe fn receive_buffered<
    'root,
    'ranges,
    'head,
    'input,
    'd: 'root,
    const FULL: bool,
    const BUILD: bool,
    Tag: Copy,
    Root,
    Q,
    P,
    Line,
    K: Copy,
    E,
>(
    state: &'root mut Root,
    ranges: &mut body::ingress::Ranges,
    chunked: &'ranges mut crate::wire::body::chunked::Chunked,
    input: crate::View<'input>,
    head: <Q::Head as crate::wire::head::Storage<Q, Line>>::Loan<'head>,
    head_len: core::num::NonZero<u32>,
    layout: sark_http::request::Layout,
    params: Q::RawParams,
    raw: Q::RawHeaders,
    response: crate::wire::response::Context,
    exchange: sark_core::life::exchange::Id<K, u64>,
    id: P::Id,
    start: usize,
    framing: sark_http::h1::framing::RequestBody<body::admit::Bound<core::num::NonZero<usize>>>,
    maximum: usize,
    limits: &sark_http::h1::chunk::Limit,
    scan: &mut <<P::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Scan,
    empty: Tag,
    fixed_tag: Tag,
    chunked_tag: Tag,
    fixed_work: P::Work<Tag>,
    chunked_work: P::Work<Tag>,
    proof: E,
) -> Result<
    Option<(
        usize,
        crate::wire::body::Payload<'ranges, 'root, 'd, P::Codec>,
    )>,
    crate::wire::parsing::Rejection<'d>,
>
where
    Q: sark_core::route::Schema,
    P: Buffering<'d, Q>,
    Q::Head: crate::wire::head::Storage<Q, Line>,
    E: body::credit::Evidence,
{
    use crate::wire::{Failure, body::Payload};
    use core::{num::NonZero, ptr};
    use sark_core::body;
    let root = ptr::from_mut(state);
    let complete = match framing {
        sark_http::h1::framing::RequestBody::Empty => (start, Payload::Empty),
        sark_http::h1::framing::RequestBody::Fixed(bound)
            if !FULL
                && <<P::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::INTAKE
                    == body::Intake::Discard =>
        {
            (start, Payload::Inline(bound))
        }
        sark_http::h1::framing::RequestBody::Fixed(bound) => {
            let total = start
                .checked_add(bound.declared().get())
                .ok_or(Failure::PayloadTooLarge)?;
            match input.as_slice().get(start..total) {
                Some(bytes) => {
                    <<P::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::scan(scan, bytes);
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
                        crate::wire::body::fixed::Fixed,
                    >>();
                    let mut pages = unsafe {
                        o3::mem::slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).ingress).cast::<
                            core::mem::MaybeUninit<<<P::Codec as body::Codec<'d>>::Buffer
                                as body::Buffer<'d>>::Ingress>>())
                    }.insert(Default::default());
                    let bytes = input.as_slice().get(start..).ok_or(Failure::BadRequest)?;
                    let used = input.as_slice().len();
                    let declared = bound.declared();
                    let remaining = NonZero::<usize>::MIN.saturating_add(total - used - 1);
                    let frame = unsafe {
                        crate::wire::body::fixed::Fixed::begin::<P::Codec>(
                            bytes,
                            declared,
                            remaining,
                            scan,
                            pages.get_mut(),
                            ranges,
                        )
                    }
                    .map_err(Failure::Fixed)?;
                    let owner =
                        <Q::Head as crate::wire::head::Storage<Q, Line>>::retain(head, head_len)?;
                    let fields = unsafe {
                        <Q::Head as crate::wire::head::Storage<Q, Line>>::owned(
                            owner, layout, params, raw,
                        )
                    }?;
                    let track = body::admit::Track::new(
                        bound,
                        <<P::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::INTAKE
                            .retention(),
                    );
                    unsafe {
                        P::initialize::<BUILD, Tag, _, _, _, _>(
                            selected, pages, fields, *scan, track, response, exchange, id, frame,
                            empty, fixed_tag, fixed_work, proof,
                        )
                    }?;
                    return Ok(None);
                }
            }
        }
        sark_http::h1::framing::RequestBody::Chunked => {
            let selected = root.cast::<BufferedSlot<'d, Q, P, Tag, K, usize, ()>>();
            let mut pages = unsafe {
                o3::mem::slot::raw::Vacant::new(
                    &mut *ptr::addr_of_mut!((*selected).ingress).cast::<core::mem::MaybeUninit<
                        <<P::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Ingress,
                    >>(),
                )
            }
            .insert(Default::default());
            match unsafe {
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
            .map_err(Failure::Chunk)?
            {
                Some((consumed, flow)) => {
                    let payload = unsafe { chunked.payload::<P::Codec>(flow, pages, ranges) }
                        .map_err(Failure::Chunk)?;
                    (consumed, payload)
                }
                None => {
                    let owner =
                        <Q::Head as crate::wire::head::Storage<Q, Line>>::retain(head, head_len)?;
                    let fields = unsafe {
                        <Q::Head as crate::wire::head::Storage<Q, Line>>::owned(
                            owner, layout, params, raw,
                        )
                    }?;
                    let track = body::admit::Plan::new(
                        <<P::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::INTAKE
                            .retention(),
                        maximum,
                        body::admit::Length::Unknown,
                    )
                    .try_open(maximum)
                    .map_err(Failure::Admission)?;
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
                            chunked_tag,
                            chunked_work,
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

unsafe fn abandon_buffered<
    'd,
    Tag: Copy,
    H,
    C: body::Buffer<'d>,
    B: body::admit::Extent,
    E: body::credit::Evidence,
>(
    tag: &mut Tag,
    empty: Tag,
    fields: &mut H,
    body: &mut body::Body<'d, C, (), (), body::admit::Open, <C as body::Buffer<'d>>::Parts, B>,
    event: &mut E,
) {
    use body::{Body, Intake, credit::Disposition};
    *tag = empty;
    let owner: o3::mem::slot::Occupied<
        '_,
        Body<'d, C, (), (), body::admit::Open, <C as body::Buffer<'d>>::Parts, B>,
    > = unsafe {
        o3::mem::slot::raw::Vacant::new(&mut *core::ptr::from_mut(body).cast()).assume_init()
    };
    if <C as body::Buffer<'d>>::INTAKE == Intake::Scan {
        unsafe {
            core::ptr::drop_in_place(fields);
        }
        drop(owner);
    } else {
        let amount = Body::release_buffered(owner);
        event.released(amount, Disposition::Discarded);
        unsafe {
            core::ptr::drop_in_place(fields);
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
    B: body::admit::Extent,
    Frame,
    Q: sark_core::route::Schema,
    ID,
    W,
    F,
    M,
    L,
>(
    mut storage: slot::raw::Vacant<'slot, BufferedInput<'d, Tag, Q, conn::Id<'d, ID>, B, Frame>>,
    body_len: usize,
    lifecycle: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    empty: Tag,
    deferred: &mut Option<fixed::Body<'d>>,
    checkpoint: usize,
    capture: &mut L::Response,
    native: &mut Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, F>,
        L::TransportTag,
        M,
    >,
) -> Option<
    slot::Occupied<
        'slot,
        body::Body<
            'd,
            Q::Body,
            (),
            (),
            body::admit::Buffered,
            <Q::Body as body::Buffer<'d>>::Parts,
        >,
    >,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    let selected = storage.get_mut().as_mut_ptr();
    drop(storage);
    use core::ptr;
    use sark_core::{
        body::{self, credit::Evidence as _},
        life,
    };
    let Input {
        tag,
        fields,
        body,
        ingress,
        ..
    } = unsafe { &mut *selected };
    lifecycle.observe(life::Event::InputFinished(exchange));
    *tag = empty;
    let owner: o3::mem::slot::Occupied<
        '_,
        body::Body<'d, Q::Body, (), (), body::admit::Open, <Q::Body as body::Buffer<'d>>::Parts, B>,
    > = unsafe { o3::mem::slot::raw::Vacant::new(&mut *ptr::from_mut(body).cast()).assume_init() };
    let body = match body::Body::into_buffered(owner, body_len) {
        Ok(body) => body,
        Err(rejected) => {
            let (owner, error) = rejected.into_parts();
            let amount = body::Body::release_buffered(owner);
            if <Q::Body as body::Buffer<'d>>::INTAKE != body::Intake::Scan {
                lifecycle
                    .body(exchange)
                    .released(amount, body::credit::Disposition::Discarded);
            }
            drive::reject::<_, _, false>(
                lifecycle,
                exchange,
                crate::wire::parsing::Rejection::Failed(crate::wire::Failure::Admission(error)),
                deferred,
            );
            unsafe {
                ptr::drop_in_place(fields);
            }
            unsafe {
                ptr::drop_in_place(ingress);
            }
            native.get_mut().truncate(checkpoint);
            *capture = Default::default();
            return None;
        }
    };
    unsafe {
        ptr::drop_in_place(ingress);
    }
    let amount = body.retained();
    if <Q::Body as body::Buffer<'d>>::INTAKE != body::Intake::Scan {
        lifecycle
            .body(exchange)
            .released(amount, body::credit::Disposition::Admitted);
    }
    Some(body)
}

/// # Safety
/// selected is the same live Parts Input used to issue progress.
unsafe fn resume_parts<
    'd,
    Tag: Copy,
    B: body::admit::Extent,
    Frame,
    E,
    Q: sark_core::route::Schema,
    K: Copy,
    L: sequence::Mode<K>,
>(
    storage: &mut slot::raw::Vacant<'_, BufferedInput<'d, Tag, Q, K, B, Frame>>,
    progress: Result<Option<crate::wire::body::fixed::Complete>, E>,
    input: &mut crate::Cursor<'_, '_>,
    ranges: &mut body::ingress::Ranges,
    deferred: &mut Option<fixed::Body<'d>>,
    body_progress: &mut crate::server::deadline::Body,
    lifecycle: &mut L,
    exchange: exchange::Id<K, u64>,
    empty: Tag,
) -> Option<crate::wire::body::fixed::Complete>
where
    E: From<body::ingress::Error>,
    crate::wire::Failure: From<E>,
{
    let selected = storage.get_mut().as_mut_ptr();
    use core::ptr;
    use sark_core::{body, life};
    let Input {
        tag,
        fields,
        body,
        ingress,
        ..
    } = unsafe { &mut *selected };
    let progress = match progress {
        Ok(Some(complete)) if <Q::Body as body::Buffer<'d>>::INTAKE == body::Intake::Retain => {
            // SAFETY: the successful parser completed this original ingress/ranges pair.
            match unsafe { body::ingress::Ingress::<'d, Q::Body>::flush(ingress, ranges) } {
                Ok(()) => Ok(Some(complete)),
                Err(error) => Err(E::from(error)),
            }
        }
        other => other,
    };
    let complete = match progress {
        Ok(complete) => complete,
        Err(error) => {
            let error = crate::wire::Failure::from(error);
            unsafe {
                abandon_buffered(tag, empty, fields, body, &mut lifecycle.body(exchange));
            }
            exchange.retire(lifecycle, life::Outcome::Cancelled);
            unsafe {
                ptr::drop_in_place(ingress);
            }
            ranges.clear();
            lifecycle.diagnostic(&error);
            *deferred = Some(error.body());
            return None;
        }
    };
    *body_progress = crate::server::deadline::Body::Progress;
    if complete.is_none() {
        input.consume_max(usize::MAX);
    }
    let mut event = lifecycle.body(exchange);
    if <Q::Body as body::Buffer<'d>>::INTAKE == body::Intake::Retain {
        if let Err(error) =
            body::ingress::Ingress::<'d, Q::Body>::append_to(ingress, body, &mut event)
        {
            let failure = match error {
                body::PushError::Body(error) => crate::wire::Failure::Admission(error),
                body::PushError::Codec(error) => {
                    let (source, error) = error.into_parts();
                    drop(source);
                    crate::wire::Failure::Assembly(error)
                }
            };
            unsafe {
                abandon_buffered(tag, empty, fields, body, &mut event);
            }
            drop(event);
            lifecycle.diagnostic(&failure);
            lifecycle.reject(exchange);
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

type Cold = crate::wire::head::Header<
    sark_http::h1::head::line::Parts,
    o3::buffer::bytes::window::Snapshot<{ sark_http::field::head::MAX_HEADER_LINE_BYTES + 2 }>,
    (),
    (),
    (),
    (),
>;

/// # Safety
/// Empty State has the selected Cold layout and tag.
pub unsafe fn receive_cold<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    Tag: Copy,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
>(
    request: sark_http::h1::head::line::Request<&mut crate::Cursor<'_, '_>>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    unrouted: Tag,
    native: Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
{
    let header = Cold::try_cold(&request.request());
    let input = request.into_source();
    let header = match header {
        Ok(header) => header,
        Err(error) => {
            return unsafe { reject_cold(state, turn, input, lifecycle, id, error, native) };
        }
    };
    unsafe {
        cold_new(
            header, 0, input, state, turn, lifecycle, id, unrouted, native,
        )
    }
}

/// # Safety
/// Empty State has the selected Cold layout and tag.
pub unsafe fn receive_stored_cold<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    Tag: Copy,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
>(
    request: sark_http::h1::head::line::Request<crate::wire::recv::Buffer>,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    unrouted: Tag,
    native: Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
{
    let header = Cold::try_cold(&request.request());
    drop(request);
    let header = match header {
        Ok(header) => header,
        Err(error) => {
            return unsafe { reject_cold(state, turn, input, lifecycle, id, error, native) };
        }
    };
    let base = header.cursor.next();
    unsafe {
        cold_new(
            header, base, input, state, turn, lifecycle, id, unrouted, native,
        )
    }
}

unsafe fn cold_new<'out, 'a, 'w, 'd: 'a + 'w, Tag: Copy, Root, Activity, Switch, ID, W, F, M, L>(
    mut header: Cold,
    base: usize,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    unrouted: Tag,
    native: Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
{
    match header.read(input.as_ref(), base) {
        Err(error) => {
            drop(header);
            unsafe { reject_cold(state, turn, input, lifecycle, id, error, native) }
        }
        Ok(None) => {
            let selected = state.cast::<Value<Tag, Cold>>();
            unsafe {
                core::ptr::addr_of_mut!((*selected).value).write(header);
                core::ptr::addr_of_mut!((*selected).tag).write(unrouted);
            }
            ControlFlow::Break(unsafe { turn.pause_head(state, input, native, lifecycle, id) })
        }
        Ok(Some(_)) => unsafe { finish_cold(header, input, state, turn, lifecycle, id, native) },
    }
}

/// # Safety
/// State is the original initialized Cold value with the selected Empty tag.
pub unsafe fn resume_cold<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    Tag: Copy,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
>(
    input: &mut crate::Cursor<'_, '_>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    empty: Tag,
    native: Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
{
    let selected = state.cast::<Value<Tag, Cold>>();
    let Value { tag, value: header } = unsafe { &mut *selected };
    let base = header.cursor.next();
    match header.read(input.as_ref(), base) {
        Err(error) => {
            *tag = empty;
            unsafe {
                core::ptr::drop_in_place(header);
            }
            unsafe { reject_cold(state, turn, input, lifecycle, id, error, native) }
        }
        Ok(None) => {
            ControlFlow::Break(unsafe { turn.pause_head(state, input, native, lifecycle, id) })
        }
        Ok(Some(_)) => {
            *tag = empty;
            let header = unsafe { core::ptr::read(header) };
            unsafe { finish_cold(header, input, state, turn, lifecycle, id, native) }
        }
    }
}

unsafe fn finish_cold<'out, 'a, 'w, 'd: 'a + 'w, Root, Activity, Switch, ID, W, F, M, L>(
    header: Cold,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    native: Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
{
    let crate::wire::head::Header {
        source,
        token,
        canonical,
        method,
        ..
    } = header;
    drop(token);
    let result = crate::wire::head::finish_cold(&source, &canonical, method);
    let exchange = lifecycle.open(turn.session, id);
    let reason = match result {
        Err(error) => crate::wire::parsing::Rejection::cold(error),
        Ok(()) => crate::wire::parsing::Rejection::Close(sark_http::h1::codec::canned::NOT_FOUND),
    };
    ControlFlow::Break(unsafe {
        turn.reject_request(state, input, lifecycle, id, exchange, (), reason, native)
    })
}

unsafe fn reject_cold<'out, 'a, 'w, 'd: 'a + 'w, Root, Activity, Switch, ID, W, F, M, L>(
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    error: sark_http::h1::head::Error<core::convert::Infallible, core::convert::Infallible>,
    native: Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    ID: Identity,
    W: wire::Spec + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
{
    let exchange = lifecycle.open(turn.session, id);
    let reason = crate::wire::parsing::Rejection::cold(error);
    ControlFlow::Break(unsafe {
        turn.reject_request(state, input, lifecycle, id, exchange, (), reason, native)
    })
}

/// Static route selection and access to its existing application fields.
pub trait Head<'env, 'd, ID, W, L, const OP: usize>: drive::Dispatch<'d, ID, W, L>
where
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    type Route;
    type Wire;
    type Tag: Copy;
    type Schema: sark_core::route::Schema;
    type Line;
    type Storage: crate::wire::head::Storage<Self::Schema, Self::Line>;
    type Admission: sark_http::h1::head::Admission + Copy;
    type State;
    type Guard: sark_core::route::guard::Guard<Self::State>;
    type Method: Copy;
    type Id;
    type IdError: Into<crate::wire::parsing::Rejection<'static>>;
    type Protocol;
    type Date<'stamp>;
    type Input<S: o3::buffer::raw::Source>;
    const METHOD: Self::Method;
    const WANT_DATE: bool;

    fn next(self: Pin<&Self>) -> Result<Self::Id, Self::IdError>;
    fn wire(input: *const [u8]) -> Self::Wire;
    fn date<'stamp>(value: Option<&'stamp [u8; 29]>) -> Self::Date<'stamp>;

    fn admitted<S: o3::buffer::raw::Source, H: core::borrow::Borrow<Self::Input<S>>>(
        admission: Self::Admission,
        head: &H,
        framing: &sark_http::h1::framing::Admission,
        canonical: &sark_http::h1::head::request::Fields,
    ) -> Result<Self::Protocol, <Self::Admission as sark_http::h1::head::Admission>::Error>;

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
        S: o3::buffer::raw::Source,
        H,
    >(
        self: Pin<&mut Self>,
        origin: O,
        end: sark_http::h1::field::End,
        fields: <Self::Schema as sark_http::request::Fields>::RawHeaders,
        params: <Self::Schema as sark_core::route::Schema>::RawParams,
        framing: sark_http::h1::framing::Admission,
        layout: sark_http::request::Layout,
        response: crate::wire::response::Context,
        protocol: Self::Protocol,
        request_id: Self::Id,
        date: Self::Date<'_>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        start: usize,
        state: *mut Self::Request,
        turn: &mut drive::Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
        application: &'env Self::State,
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
        drive::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        O: Origin<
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
        H: core::borrow::Borrow<Self::Input<S>>;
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
    end: sark_http::h1::field::End,
    fields: <D::Schema as sark_http::request::Fields>::RawHeaders,
    admission: D::Admission,
    canonical: sark_http::h1::head::request::Fields,
    params: <D::Schema as sark_core::route::Schema>::RawParams,
    method: sark_http::payload::response::Method,
    state: *mut D::Request,
    turn: &mut drive::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    lifecycle: &mut L,
    clock: &crate::server::date::Clock,
    id: conn::Id<'d, ID>,
    application: &'env D::State,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Head<'env, 'd, ID, W, L, OP>,
    O: Origin<'input, 'cursor, 'fresh, FRESH, D::Schema, D::Storage, D::Line>,
    O::Head: Check<'d, D::State, D::Guard, D::Method> + core::borrow::Borrow<D::Input<O::Wire>>,
    crate::wire::Failure: From<<D::Admission as sark_http::h1::head::Admission>::Error>,
{
    use core::borrow::Borrow;
    use sark_http::h1::head;
    let head = origin.head();
    let parts = Borrow::<head::line::Parts>::borrow(head);
    let (framing, layout) = match crate::wire::head::admit::<
        <D::Schema as sark_http::request::Fields>::Error,
        <D::Admission as head::Admission>::Error,
    >(parts, &canonical, method)
    {
        Ok(value) => value,
        Err(error) => {
            let (input, source) = origin.into_parts();
            return unsafe {
                reject_head(state, turn, input, lifecycle, id, source, error, native)
            };
        }
    };
    let protocol = match D::admitted::<O::Wire, _>(admission, head, &framing, &canonical) {
        Ok(value) => value,
        Err(error) => {
            let (input, source) = origin.into_parts();
            return unsafe {
                reject_head(
                    state,
                    turn,
                    input,
                    lifecycle,
                    id,
                    source,
                    head::Error::<<D::Schema as sark_http::request::Fields>::Error, _>::Admission(
                        error,
                    ),
                    native,
                )
            };
        }
    };
    let connection = if canonical
        .routing
        .connection()
        .is_persistent(parts.version())
    {
        Connection::KeepAlive
    } else {
        Connection::Close
    };
    let response = crate::wire::response::Context::new(method, parts.version())
        .with_connection(connection)
        .with_coding(canonical.message.coding());
    let stamp = if D::WANT_DATE || <O::Head as Check<'d, D::State, D::Guard, D::Method>>::ACTIVE {
        Some(clock.load())
    } else {
        None
    };
    let request_id = match D::next(core.as_ref()) {
        Ok(request_id) => request_id,
        Err(reason) => {
            let (input, source) = origin.into_parts();
            let exchange = lifecycle.open(turn.session, id);
            return ControlFlow::Break(unsafe {
                turn.reject_request(
                    state,
                    input,
                    lifecycle,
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
            let checked =
                Check::<'d, D::State, D::Guard, D::Method>::check(head, D::METHOD, application);
            match checked {
                ControlFlow::Continue(()) => break 'guard,
                ControlFlow::Break(reply) => <<D::Guard as sark_core::route::guard::Guard<
                    D::State,
                >>::Reply<'_, 'd, ()> as dispatch::Response<'_, 'd>>::consume(
                    reply,
                    crate::wire::output::Encoder {
                        native,
                        date: crate::wire::output::Headers {
                            value: match &stamp {
                                Some(stamp) => Some(stamp.as_bytes()),
                                None => None,
                            },
                            server: sark_http::h1::head::response::Server::Include,
                            response: response.with_connection(Connection::Close),
                        },
                        mode: crate::wire::output::Mode::<()>::Plain,
                        id: None,
                        capture: &mut turn.capture,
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
                lifecycle,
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
    let exchange = lifecycle.open(turn.session, id);
    let start = if FRESH {
        end.wire_len().get() as usize
    } else {
        0
    };
    unsafe {
        D::execute::<FRESH, O, O::Wire, O::Head>(
            core,
            origin,
            end,
            fields,
            params,
            framing,
            layout,
            response,
            protocol,
            request_id,
            date,
            exchange,
            start,
            state,
            turn,
            lifecycle,
            id,
            application,
            native,
        )
    }
}

fn admit_body<const EMPTY: bool>(
    framing: sark_http::h1::framing::RequestBody,
    maximum: usize,
) -> Result<
    sark_http::h1::framing::RequestBody<body::admit::Bound<core::num::NonZero<usize>>>,
    crate::wire::Failure,
> {
    use crate::wire::Failure;
    use body::admit::Bound;
    use sark_http::h1::framing::RequestBody;
    match framing {
        RequestBody::Fixed(declared) => {
            let bound =
                Bound::try_fixed(declared, maximum).map_err(|_| Failure::PayloadTooLarge)?;
            if EMPTY {
                return Err(Failure::BadRequest);
            }
            Ok(RequestBody::Fixed(bound))
        }
        RequestBody::Empty => Ok(RequestBody::Empty),
        RequestBody::Chunked => {
            if EMPTY {
                return Err(Failure::BadRequest);
            }
            Ok(RequestBody::Chunked)
        }
    }
}

pub fn admit_upgrade<S: o3::buffer::raw::Source>(
    admission: crate::wire::head::Upgrade,
    request: &sark_http::h1::head::line::Request<S>,
    framing: &sark_http::h1::framing::Admission,
    canonical: &sark_http::h1::head::request::Fields,
) -> Result<
    (
        [u8; 28],
        Option<sark_http::request::span::Span>,
        Option<sark_http::request::span::Span>,
    ),
    sark_ws::upgrade::Error,
> {
    let line = request.request();
    let accept = admission.finish(
        line.method(),
        line.target(),
        line.version(),
        framing.body(),
        canonical.routing.connection(),
        b"",
    )?;
    Ok((accept, admission.origin(), admission.cookie()))
}

fn write_response<
    'value,
    'env,
    'out,
    'a,
    'w,
    'd,
    const HEAD: bool,
    const FRESH: bool,
    const POLLED: bool,
    const REPEAT: bool,
    ID,
    W,
    L,
    Frame,
    M,
    R,
    State,
    V,
    Zip,
    A,
    O,
>(
    source: &HeadData<Schema<R, State>, O>,
    value: &'value mut V,
    application: &'env State,
    date: Option<&[u8; 29]>,
    response: crate::wire::response::Context,
    gzip: &mut Zip,
    input: &[u8],
    consumed: &mut usize,
    remaining: &mut u32,
    minimum: usize,
    checkpoint: usize,
    lifecycle: &mut L,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    deferred: &mut Option<fixed::Body<'d>>,
    capture: &mut L::Response,
    destination: A,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
) -> Written<
    'd,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
    Full<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
    (A::Key, A::Member),
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
    Frame: data::raw::Payload<'d>,
    M: exec::Mode,
    R: sark_core::manifold::Route<State>
        + crate::route::PolicyOf
        + sark_core::manifold::Invoke<'d, State, &'value mut V>,
    Zip: sark_http::payload::compress::Compression,
    A: Destination<R::Stream<'d>>,
    L::Response: Capture<A::Capture>,
    O: sark_http::request::Source,
{
    use crate::wire::output::Written;
    let completion = 'reply: {
        let request =
            match <Schema<R, State> as sark_core::route::Project<'d, &'value mut V>>::try_view::<O>(
                source, value,
            ) {
                Ok(request) => request,
                Err(error) => {
                    drop(destination);
                    break 'reply Written::Rejected(
                        native,
                        crate::wire::Failure::Route(
                            <Schema<R, State> as sark_core::route::Project<
                                'd,
                                &'value mut V,
                            >>::reject(error),
                        ),
                    );
                }
            };
        let reply = <R as sark_core::manifold::Invoke<'d, State, &'value mut V>>::invoke::<O>(
            request,
            application,
        );
        let headers = crate::wire::output::Headers {
            value: date,
            server: R::POLICY.server,
            response,
        };
        let mode = if POLLED {
            crate::wire::output::Mode::new::<false>(R::POLICY.mode, response.coding(), gzip)
        } else {
            crate::wire::output::Mode::new::<true>(R::POLICY.mode, response.coding(), gzip)
        };
        if !POLLED && let Some(head) = <<R as sark_core::manifold::Invoke<'d, State, &'value mut V>>::Response<'_> as dispatch::Response<'_, 'd, R>>::DECLARED
        && headers.try_declared(&head, &mode, native.get_mut().header(), capture)
    {
        drop(reply);
        drop(destination);
        if FRESH && REPEAT && R::DECLARATION.is_some()
            && <L as crate::server::deadline::Mode<'d, ID>>::REPEAT.is_some()
        {
            *consumed += unsafe { crate::wire::output::sink::raw::repeat(
                response.connection(), input, *consumed, &mut native.get_mut().header(),
                remaining, minimum, checkpoint,
            ) };
        }
        break 'reply Written::Inline(native);
    }
        <<R as sark_core::manifold::Invoke<'d, State, &'value mut V>>::Response<'_> as dispatch::Response<'_, 'd, R>>::consume(
        reply, crate::wire::output::Encoder {
            native, date: headers, mode, id: None, capture, stream: destination,
        },
    )
    };
    if !HEAD
        && !POLLED
        && let Written::Rejected(_, cause) = &completion
    {
        exchange.retire(lifecycle, sark_core::life::Outcome::Rejected);
        lifecycle.diagnostic(cause);
        *deferred = Some(cause.body());
    }
    completion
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
    Root,
    Activity,
    Switch,
    Frame,
    M,
    Key,
    Member,
    Source,
>(
    completion: Written<
        'd,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
        Full<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
        (Key, Member),
    >,
    quota: [&mut u32; Q],
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    response: crate::wire::response::Context,
    consumed: usize,
    discard: usize,
    source: Source,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
    Root: drive::Request,
    Activity: drive::Activity<Key> + drive::Activity,
    Switch: crate::switch::Engine<'d>,
    Frame: data::raw::Payload<'d>,
    M: exec::Mode,
{
    use crate::wire::output::Written;
    use crate::wire::{Failure, parsing::Rejection};
    use sark_core::life::{
        self,
        response::{Capture, Record},
    };
    let checkpoint = turn.checkpoint;
    let native = match completion {
        Written::Inline(mut native) => {
            if POLLED {
                drop(source);
                if HEAD {
                    lifecycle.observe(life::Event::InputFinished(exchange));
                }
                lifecycle.commit(turn.session, exchange, 0, Default::default());
                exchange.retire(lifecycle, life::Outcome::Completed);
                if let Err(error) = input.advance(consumed) {
                    turn.ranges.clear();
                    let cause = Failure::Input(error);
                    lifecycle.diagnostic(&cause);
                    *turn.deferred_action = Some(cause.body());
                    native.get_mut().truncate(checkpoint);
                    turn.capture = Default::default();
                    return ControlFlow::Break(unsafe {
                        turn.idle(state, input, native, lifecycle, id)
                    });
                }
                turn.ranges.clear();
                turn.connection = turn.connection.join(response.connection());
                turn.capture = Default::default();
                return ControlFlow::Continue(native);
            }
            if let Err(error) = drive::advance_request::<HEAD, _, _>(
                lifecycle,
                exchange,
                input,
                turn.ranges,
                turn.discard_remaining,
                &mut turn.connection,
                consumed,
                discard,
                response.connection(),
            ) {
                drive::reject::<_, _, HEAD>(
                    lifecycle,
                    exchange,
                    Rejection::Failed(Failure::Input(error)),
                    turn.deferred_action,
                );
                drop(source);
                native.get_mut().truncate(checkpoint);
                turn.capture = Default::default();
                return ControlFlow::Break(unsafe {
                    turn.idle(state, input, native, lifecycle, id)
                });
            }
            drive::commit_inline(lifecycle, turn.session, exchange, &mut turn.capture);
            drive::retire(lifecycle, exchange, &mut turn.capture, source);
            return if discard == 0 || *turn.discard_remaining == 0 {
                ControlFlow::Continue(native)
            } else {
                ControlFlow::Break(turn.flush(input, native))
            };
        }
        Written::Fixed(mut native, body) => {
            if let Err(error) = drive::advance_request::<HEAD, _, _>(
                lifecycle,
                exchange,
                input,
                turn.ranges,
                turn.discard_remaining,
                &mut turn.connection,
                consumed,
                discard,
                response.connection(),
            ) {
                drive::reject::<_, _, HEAD>(
                    lifecycle,
                    exchange,
                    Rejection::Failed(Failure::Input(error)),
                    turn.deferred_action,
                );
                drop(source);
                native.get_mut().truncate(checkpoint);
                turn.capture = Default::default();
                return ControlFlow::Break(unsafe {
                    turn.idle(state, input, native, lifecycle, id)
                });
            }
            drive::commit_fixed(lifecycle, turn.session, exchange, &mut turn.capture, &body);
            drive::retire(lifecycle, exchange, &mut turn.capture, source);
            if o3::buffer::write::Sink::write_slice(&mut native.get_mut().header(), body.as_slice())
                .is_err()
            {
                return ControlFlow::Break(turn.complete(
                    input,
                    Output::stage(native, body),
                    lifecycle,
                    id,
                ));
            }
            return if discard == 0 || *turn.discard_remaining == 0 {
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
            <Activity as drive::Activity<Key>>::park(turn.active, key);
            drop(source);
            if HEAD {
                lifecycle.observe(life::Event::InputFinished(exchange));
            }
            lifecycle.commit(turn.session, exchange, 0, Default::default());
            lifecycle.observe(life::Event::TaskAdmitted(exchange));
            if let Err(error) = input.advance(consumed) {
                turn.ranges.clear();
                let cause = Failure::Input(error);
                lifecycle.diagnostic(&cause);
                *turn.deferred_action = Some(cause.body());
                native.get_mut().truncate(checkpoint);
                turn.capture = Default::default();
                drop(member);
                return ControlFlow::Break(unsafe {
                    turn.idle(state, input, native, lifecycle, id)
                });
            }
            turn.ranges.clear();
            turn.connection = turn.connection.join(response.connection());
            turn.capture = Default::default();
            drop(member);
            return ControlFlow::Break(turn.stream(input, native));
        }
        Written::Rejected(mut native, cause) => {
            if POLLED {
                drop(source);
                drive::reject::<_, _, HEAD>(
                    lifecycle,
                    exchange,
                    Rejection::Failed(cause),
                    turn.deferred_action,
                );
            } else if HEAD {
                drive::reject::<_, _, HEAD>(
                    lifecycle,
                    exchange,
                    Rejection::Failed(cause),
                    turn.deferred_action,
                );
                drop(source);
            } else {
                drop(cause);
                drop(source);
            }
            native.get_mut().truncate(checkpoint);
            turn.capture = Default::default();
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) });
        }
    };
    if let Err(error) = drive::advance_request::<HEAD, _, _>(
        lifecycle,
        exchange,
        input,
        turn.ranges,
        turn.discard_remaining,
        &mut turn.connection,
        consumed,
        discard,
        response.connection(),
    ) {
        drive::reject::<_, _, HEAD>(
            lifecycle,
            exchange,
            Rejection::Failed(Failure::Input(error)),
            turn.deferred_action,
        );
        drop(source);
        let mut native = Output::clear(native);
        native.get_mut().truncate(checkpoint);
        turn.capture = Default::default();
        return ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) });
    }
    match <L::Response as Capture<dispatch::Sync>>::record(&mut turn.capture) {
        None => {
            drive::retire(lifecycle, exchange, &mut turn.capture, source);
            ControlFlow::Break(turn.complete(input, native, lifecycle, id))
        }
        Some(record) => {
            let fact = core::mem::take(record);
            drive::copied(lifecycle, exchange, fact);
            let (native, charge) = Output::measure_observed(native);
            let len = native.charge().bytes().get();
            let linked = match fact {
                Record::Linked => charge,
                Record::Copied(_) | Record::None => Default::default(),
            };
            lifecycle.commit_link(turn.session, exchange, len, charge, linked);
            drive::retire(lifecycle, exchange, &mut turn.capture, source);
            ControlFlow::Break(turn.complete(input, native, lifecycle, id))
        }
    }
}

/// # Safety
/// All selected request-field loans have ended before state is observed.
unsafe fn publish_connect<
    'out,
    'a,
    'w,
    'd,
    const HEAD: bool,
    const FAMILY: usize,
    ID,
    W,
    L,
    Root,
    Activity,
    Switch,
    Frame,
    M,
    Session,
    Factory,
    Source,
>(
    completion: Result<Session, crate::wire::Failure>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    response: crate::wire::response::Context,
    consumed: usize,
    source: Source,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
    Root: drive::Request,
    Activity: drive::Activity,
    Frame: data::raw::Payload<'d>,
    M: exec::Mode,
    Factory: sark_core::duplex::Construct<Session, FAMILY>,
    <Factory as sark_core::duplex::Construct<Session, FAMILY>>::Output:
        sark_core::duplex::Session<'d>,
    Switch: crate::switch::Engine<
            'd,
            Raw = sark_core::duplex::machine::Machine<
                'd,
                <Factory as sark_core::duplex::Construct<Session, FAMILY>>::Output,
            >,
        >,
{
    let raw = match completion {
        Ok(session) => {
            sark_core::duplex::machine::Machine::new(<Factory as sark_core::duplex::Construct<
                Session,
                FAMILY,
            >>::construct(session))
        }
        Err(error) => {
            drop(source);
            if HEAD {
                return ControlFlow::Break(unsafe {
                    turn.reject_request(
                        state,
                        input,
                        lifecycle,
                        id,
                        exchange,
                        (),
                        crate::wire::parsing::Rejection::Failed(error),
                        native,
                    )
                });
            }
            drive::reject::<_, _, false>(
                lifecycle,
                exchange,
                crate::wire::parsing::Rejection::Failed(error),
                turn.deferred_action,
            );
            native.get_mut().truncate(turn.checkpoint);
            turn.capture = Default::default();
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) });
        }
    };
    ControlFlow::Break(unsafe {
        finish_duplex::<HEAD, false, Root, Activity, Switch, ID, W, Frame, M, L, _>(
            state, turn, input, lifecycle, id, exchange, response, consumed, source, raw, native,
        )
    })
}

impl<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'env,
    'out,
    'a,
    'w,
    'd,
    'zip,
    'stamp,
    const FRESH: bool,
    const POLLED: bool,
    const REPEAT: bool,
    const Q: usize,
    const OP: usize,
    D,
    ID,
    W,
    L,
    R,
    State,
    O,
    V,
    Zip,
    A,
>
    sealed::Finish<
        'input,
        'cursor,
        'fresh,
        'env,
        'd,
        FRESH,
        POLLED,
        REPEAT,
        Q,
        0,
        false,
        OP,
        D,
        ID,
        W,
        L,
        O,
        V,
        Option<&'stamp [u8; 29]>,
        &'zip mut Zip,
        A,
    > for Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
    D: Head<
            'env,
            'd,
            ID,
            W,
            L,
            OP,
            Route = R,
            State = State,
            Schema = Schema<R, State>,
            Wire = *const [u8],
        >,
    D::Activity: drive::Activity<A::Key>,
    R: sark_core::manifold::Route<State> + crate::route::PolicyOf,
    Schema<R, State>: sark_core::route::Schema<Head = D::Storage>,
    O: Origin<'input, 'cursor, 'fresh, FRESH, Schema<R, State>, D::Storage, D::Line>,
    Zip: sark_http::payload::compress::Compression,
    A: Destination<R::Stream<'d>>,
    L::Response: Capture<A::Capture>,
    for<'value> R: sark_core::manifold::Invoke<'d, State, &'value mut V>,
{
    unsafe fn finish<'view, 'turn, Value: core::borrow::BorrowMut<V>>(
        self,
        source: slot::Occupied<'_, O::Complete<'view>>,
        mut value: Value,
        input: *mut crate::Cursor<'cursor, 'fresh>,
        wire: D::Wire,
        state: *mut D::Request,
        turn: *mut drive::Turn<'turn, 'd, D::Activity, L::Session, D::Switch, L::Response>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        response: crate::wire::response::Context,
        application: &'env State,
        date: Option<&'stamp [u8; 29]>,
        gzip: &'zip mut Zip,
        quota: [&mut u32; Q],
        destination: A,
        mut consumed: usize,
        discard: usize,
    ) -> ControlFlow<drive::Completion, Self> {
        let completion = unsafe {
            write_response::<
                true,
                FRESH,
                POLLED,
                REPEAT,
                ID,
                W,
                L,
                D::Frame,
                D::Mode,
                R,
                State,
                _,
                Zip,
                A,
                _,
            >(
                core::borrow::Borrow::<HeadData<Schema<R, State>, O::Backing<'view>>>::borrow(
                    &*source,
                ),
                core::borrow::BorrowMut::<V>::borrow_mut(&mut value),
                application,
                date,
                response,
                gzip,
                &*wire,
                &mut consumed,
                &mut *ptr::addr_of_mut!((*turn).remaining),
                (*turn).minimum,
                (*turn).checkpoint,
                lifecycle,
                exchange,
                &mut **ptr::addr_of_mut!((*turn).deferred_action),
                &mut *ptr::addr_of_mut!((*turn).capture),
                destination,
                self,
            )
        };
        drop(value);
        let source = O::release(source.into_inner());
        unsafe {
            publish_response::<
                true,
                POLLED,
                Q,
                ID,
                W,
                L,
                D::Request,
                D::Activity,
                D::Switch,
                D::Frame,
                D::Mode,
                A::Key,
                A::Member,
                _,
            >(
                completion,
                quota,
                state,
                &mut *turn,
                &mut *input,
                lifecycle,
                id,
                exchange,
                response,
                consumed,
                discard,
                source,
            )
        }
    }
}

impl<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'env,
    'out,
    'a,
    'w,
    'd,
    const FRESH: bool,
    const FAMILY: usize,
    const OP: usize,
    D,
    ID,
    W,
    L,
    R,
    State,
    O,
    V,
>
    sealed::Finish<
        'input,
        'cursor,
        'fresh,
        'env,
        'd,
        FRESH,
        true,
        false,
        0,
        FAMILY,
        true,
        OP,
        D,
        ID,
        W,
        L,
        O,
        V,
        (),
        (),
        (),
    > for Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>
where
    'd: 'a + 'w + 'env,
    ID: Identity,
    W: wire::Spec + 'd,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
    D: Head<
            'env,
            'd,
            ID,
            W,
            L,
            OP,
            Route = R,
            State = State,
            Schema = DuplexRequest<'env, R, State>,
            Wire = (),
        > + sark_core::duplex::Construct<R::Session, FAMILY>,
    R: sark_core::duplex::Route<'env, State>,
    R::Session: sark_core::duplex::Session<'d>,
    DuplexRequest<'env, R, State>: sark_core::route::Schema<Head = D::Storage>,
    O: Origin<'input, 'cursor, 'fresh, FRESH, DuplexRequest<'env, R, State>, D::Storage, D::Line>,
    for<'value> DuplexRequest<'env, R, State>: sark_core::route::Project<'d, &'value mut V>,
    <D as sark_core::duplex::Construct<R::Session, FAMILY>>::Output: sark_core::duplex::Session<'d>,
    D::Switch: crate::switch::Engine<
            'd,
            Raw = sark_core::duplex::machine::Machine<
                'd,
                <D as sark_core::duplex::Construct<R::Session, FAMILY>>::Output,
            >,
        >,
{
    unsafe fn finish<'view, 'turn, Value: core::borrow::BorrowMut<V>>(
        self,
        source: slot::Occupied<'_, O::Complete<'view>>,
        mut value: Value,
        input: *mut crate::Cursor<'cursor, 'fresh>,
        _: D::Wire,
        state: *mut D::Request,
        turn: *mut drive::Turn<'turn, 'd, D::Activity, L::Session, D::Switch, L::Response>,
        lifecycle: &mut L,
        id: conn::Id<'d, ID>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        response: crate::wire::response::Context,
        application: &'env State,
        _: (),
        _: (),
        _: [&mut u32; 0],
        _: (),
        consumed: usize,
        _: usize,
    ) -> ControlFlow<drive::Completion, Self> {
        let completion = open_duplex_value::<R, State, O::Backing<'view>, _>(
            core::borrow::Borrow::<HeadData<DuplexRequest<'env, R, State>, O::Backing<'view>>>::borrow(&*source),
            core::borrow::BorrowMut::<V>::borrow_mut(&mut value), application,
        );
        drop(value);
        let source = O::release(source.into_inner());
        unsafe {
            publish_connect::<
                true,
                FAMILY,
                ID,
                W,
                L,
                D::Request,
                D::Activity,
                D::Switch,
                D::Frame,
                D::Mode,
                R::Session,
                D,
                _,
            >(
                completion,
                state,
                &mut *turn,
                &mut *input,
                lifecycle,
                id,
                exchange,
                response,
                consumed,
                source,
                self,
            )
        }
    }
}

/// # Safety
/// State owns the selected layouts. Input and Turn retain their original loans until the
/// terminal consumes the completed head and value; no parent destructor remains active.
pub unsafe fn receive_request<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'env,
    'out,
    'a,
    'w,
    'd,
    'turn,
    const FRESH: bool,
    const EMPTY: bool,
    const POLLED: bool,
    const REPEAT: bool,
    const Q: usize,
    const FAMILY: usize,
    const CONNECT: bool,
    const OP: usize,
    D,
    ID,
    W,
    L,
    Request,
    Date,
    Zip,
    P,
    A,
    O,
>(
    origin: O,
    end: sark_http::h1::field::End,
    mut fields: <Request as sark_http::request::Fields>::RawHeaders,
    params: <Request as sark_core::route::Schema>::RawParams,
    framing: sark_http::h1::framing::Admission,
    layout: sark_http::request::Layout,
    response: crate::wire::response::Context,
    date: Date,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    start: usize,
    state: *mut D::Request,
    turn: &mut drive::Turn<'turn, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    application: &'env D::State,
    gzip: Zip,
    reserve: P,
    quota: [&mut u32; Q],
    maximum: usize,
    limits: &sark_http::h1::chunk::Limit,
    empty: D::Tag,
    fixed_tag: D::Tag,
    chunked_tag: D::Tag,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
    D: Head<'env, 'd, ID, W, L, OP, Schema = Request>,
    Request: sark_core::route::Schema<Head = D::Storage>,
    Request::Body: body::Buffer<'d>,
    P: Reserve<Q>,
    A: From<P::Permit>,
    O: Origin<'input, 'cursor, 'fresh, FRESH, Request, D::Storage, D::Line>,
    O::Head: core::borrow::Borrow<QueryInput<Request, O::Wire>>,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>: sealed::Finish<
            'input,
            'cursor,
            'fresh,
            'env,
            'd,
            FRESH,
            POLLED,
            REPEAT,
            Q,
            FAMILY,
            CONNECT,
            OP,
            D,
            ID,
            W,
            L,
            O,
            <Request::Body as body::Codec<'d>>::Output<(), ()>,
            Date,
            Zip,
            A,
        >,
    for<'frame> Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>:
        sealed::Finish<
                'input,
                'cursor,
                'fresh,
                'env,
                'd,
                FRESH,
                POLLED,
                REPEAT,
                Q,
                FAMILY,
                CONNECT,
                OP,
                D,
                ID,
                W,
                L,
                O,
                <Request::Body as body::Buffer<'d>>::Ready<'frame>,
                Date,
                Zip,
                A,
            >,
    for<'frame, 'ranges> Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>:
        sealed::Finish<
                'input,
                'cursor,
                'fresh,
                'env,
                'd,
                FRESH,
                POLLED,
                REPEAT,
                Q,
                FAMILY,
                CONNECT,
                OP,
                D,
                ID,
                W,
                L,
                O,
                <Request::Body as body::Buffer<'d>>::Ranged<'frame, 'ranges, u32>,
                Date,
                Zip,
                A,
            >,
{
    use crate::wire::{Failure, body::Payload, parsing::Rejection};
    use core::borrow::Borrow;
    use sark_core::{
        body::{self, credit::Evidence as _},
        route,
    };
    let turn_ptr = ptr::from_mut(turn);
    let turn = unsafe { &mut *turn_ptr };
    let rejection = 'head: {
        let mut proof = lifecycle.body(exchange);
        if CONNECT && response.connection() == Connection::Close {
            break 'head Rejection::Failed(Failure::BadRequest);
        }
        let framing_body = match admit_body::<EMPTY>(framing.body(), maximum) {
            Ok(body) => body,
            Err(error) => break 'head Rejection::Failed(error),
        };
        proof.head();
        if <<Request as route::Schema>::Query as route::field::query::Fields<
            Request,
        >>::parse_input::<O::Wire>(&mut fields, Borrow::borrow(origin.head()))
        .is_err()
        {
            break 'head Rejection::Close(sark_http::h1::codec::canned::BAD_REQUEST);
        }
        let (input, source) = origin.into_parts();
        let input_ptr = ptr::from_mut(&mut *input);
        let view = unsafe { &*input_ptr }.view();
        let head_loan = O::loan(&source, view);
        let rejection = 'body: {
            let mut scan = Default::default();
            let (consumed, received) = if EMPTY {
                drop(proof);
                (start, Payload::Empty)
            } else {
                let progress = unsafe {
                    receive_buffered::<
                        POLLED,
                        false,
                        D::Tag,
                        D::Request,
                        Request,
                        BufferedInput<'d, D::Tag, Request, conn::Id<'d, ID>, usize, ()>,
                        D::Line,
                        _,
                        _,
                    >(
                        &mut *state,
                        turn.ranges,
                        turn.chunked,
                        view,
                        head_loan,
                        end.wire_len(),
                        layout,
                        params,
                        fields,
                        response,
                        exchange,
                        (),
                        start,
                        framing_body,
                        maximum,
                        limits,
                        &mut scan,
                        empty,
                        fixed_tag,
                        chunked_tag,
                        (),
                        (),
                        proof,
                    )
                };
                match progress {
                    Ok(Some(complete)) => complete,
                    pending @ Ok(None) => {
                        drop(pending);
                        input.consume_max(usize::MAX);
                        drop(source);
                        turn.capture = Default::default();
                        return ControlFlow::Break(if framing.expectation().is_continue() {
                            native.get_mut().truncate(turn.checkpoint);
                            turn.interim(input, native, lifecycle, id)
                        } else {
                            unsafe { turn.idle(state, input, native, lifecycle, id) }
                        });
                    }
                    Err(error) => break 'body error,
                }
            };
            let len = received.len();
            let discard = if POLLED {
                0
            } else {
                match (
                    <Request::Body as body::Buffer<'d>>::INTAKE,
                    received.length(),
                ) {
                    (body::Intake::Discard, body::admit::Length::Known(len)) => len,
                    _ => 0,
                }
            };
            let mut source = mem::ManuallyDrop::new('completed: {
                let rejected;
                {
                    let completed = unsafe {
                        O::complete(source, view, end.wire_len(), layout, params, fields)
                    };
                    match completed {
                        Ok(source) => break 'completed source,
                        Err(error) => rejected = error,
                    }
                }
                let (owner, error) = rejected.into_parts();
                drop(received);
                return ControlFlow::Break(unsafe {
                    turn.reject_request(
                        state,
                        input,
                        lifecycle,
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
            let rejection = 'value: {
                let received = received;
                if EMPTY {
                    let origin = match <Request::Body as body::Buffer<'d>>::INTAKE.retention() {
                        body::admit::Retention::Retained => match view.try_get(start..start) {
                            Ok(value) => value.as_slice(),
                            Err(error) => {
                                break 'value Rejection::Failed(Failure::Input(
                                    crate::wire::InputError::Range(error),
                                ));
                            }
                        },
                        body::admit::Retention::Discarded => &[],
                    };
                    drop(received);
                    let destination = match reserve.reserve(&quota) {
                        Ok(permit) => A::from(permit),
                        Err(reason) => {
                            drop(source);
                            return ControlFlow::Break(unsafe {
                                turn.reject_request(
                                    state,
                                    input,
                                    lifecycle,
                                    id,
                                    exchange,
                                    (),
                                    reason.into(),
                                    native,
                                )
                            });
                        }
                    };
                    let mut value = mem::ManuallyDrop::new(
                        <Request::Body as body::Buffer<'d>>::empty_at(origin),
                    );
                    let value: slot::Occupied<'_, <Request::Body as body::Buffer<'d>>::Ready<'_>> = unsafe {
                        slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *value).cast())
                            .assume_init()
                    };
                    return unsafe {
                        sealed::Finish::<
                            'input,
                            'cursor,
                            'fresh,
                            'env,
                            'd,
                            FRESH,
                            POLLED,
                            REPEAT,
                            Q,
                            FAMILY,
                            CONNECT,
                            OP,
                            D,
                            ID,
                            W,
                            L,
                            O,
                            <Request::Body as body::Buffer<'d>>::Ready<'_>,
                            _,
                            _,
                            _,
                        >::finish(
                            native,
                            source,
                            value,
                            input_ptr,
                            D::wire(if FRESH && REPEAT {
                                view.as_slice()
                            } else {
                                &[]
                            }),
                            state,
                            turn_ptr,
                            lifecycle,
                            id,
                            exchange,
                            response,
                            application,
                            date,
                            gzip,
                            quota,
                            destination,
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
                            let payload = (
                                <Request::Body as body::Buffer<'d>>::INTAKE.retention(),
                                received,
                            );
                            match payload {
                                (
                                    body::admit::Retention::Discarded,
                                    payload @ (Payload::Empty | Payload::Inline(_)),
                                ) => {
                                    drop(payload);
                                    break 'payload &[];
                                }
                                (body::admit::Retention::Discarded, payload)
                                | (_, payload @ Payload::Discarded(_)) => {
                                    drop(payload);
                                    if let Err(error) = body::admit::Plan::new(
                                        <Request::Body as body::Buffer<'d>>::INTAKE.retention(),
                                        maximum,
                                        body::admit::Length::Unknown,
                                    )
                                    .try_admit(maximum, len)
                                    {
                                        break 'value Rejection::Failed(Failure::Admission(error));
                                    }
                                    break 'payload &[];
                                }
                                (_, payload @ (Payload::Empty | Payload::Inline(_))) => {
                                    drop(payload);
                                    let bytes = match view.try_get(start..consumed) {
                                        Ok(value) => value.as_slice(),
                                        Err(error) => {
                                            break 'value Rejection::Failed(Failure::Input(
                                                crate::wire::InputError::Range(error),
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
                            o3::buffer::hold::raw::Set::from_parts(
                                view.as_slice(),
                                chunks.into_ranges(),
                                len,
                            )
                        };
                        if let Err(error) = body::admit::Plan::new(
                            <Request::Body as body::Buffer<'d>>::INTAKE.retention(),
                            maximum,
                            body::admit::Length::Unknown,
                        )
                        .try_admit(maximum, len)
                        {
                            break 'value Rejection::Failed(Failure::Admission(error));
                        }
                        let destination = match reserve.reserve(&quota) {
                            Ok(permit) => A::from(permit),
                            Err(reason) => {
                                drop(source);
                                return ControlFlow::Break(unsafe {
                                    turn.reject_request(
                                        state,
                                        input,
                                        lifecycle,
                                        id,
                                        exchange,
                                        (),
                                        reason.into(),
                                        native,
                                    )
                                });
                            }
                        };
                        let normalized = 'normalized: {
                            let error;
                            {
                                let normalized =
                                    <Request::Body as body::Buffer<'d>>::ranges(spans, scan, len);
                                match normalized {
                                    Ok(value) => break 'normalized value,
                                    Err(cause) => error = cause,
                                }
                            }
                            let source = O::release(source.into_inner());
                            if POLLED {
                                drop(source);
                                lifecycle.reject(exchange);
                                lifecycle.diagnostic(&error);
                                *turn.deferred_action = Some(
                                    Failure::Route(
                                        <Request::Body as body::Buffer<'d>>::reject_fresh(&error),
                                    )
                                    .body(),
                                );
                            } else {
                                lifecycle.reject(exchange);
                                lifecycle.diagnostic(&error);
                                *turn.deferred_action = Some(
                                    Failure::Route(
                                        <Request::Body as body::Buffer<'d>>::reject_fresh(&error),
                                    )
                                    .body(),
                                );
                                drop(source);
                            }
                            native.get_mut().truncate(turn.checkpoint);
                            turn.capture = Default::default();
                            drop(destination);
                            return ControlFlow::Break(unsafe {
                                turn.idle(state, input, native, lifecycle, id)
                            });
                        };
                        match normalized {
                            ControlFlow::Continue(value) => {
                                let mut value = mem::ManuallyDrop::new(value);
                                let value: slot::Occupied<
                                    '_,
                                    <Request::Body as body::Buffer<'d>>::Ranged<'_, '_, u32>,
                                > = unsafe {
                                    slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *value).cast())
                                        .assume_init()
                                };
                                return unsafe {
                                    sealed::Finish::<
                                        'input,
                                        'cursor,
                                        'fresh,
                                        'env,
                                        'd,
                                        FRESH,
                                        POLLED,
                                        REPEAT,
                                        Q,
                                        FAMILY,
                                        CONNECT,
                                        OP,
                                        D,
                                        ID,
                                        W,
                                        L,
                                        O,
                                        <Request::Body as body::Buffer<'d>>::Ranged<'_, '_, u32>,
                                        _,
                                        _,
                                        _,
                                    >::finish(
                                        native,
                                        source,
                                        value,
                                        input_ptr,
                                        D::wire(if FRESH && REPEAT {
                                            view.as_slice()
                                        } else {
                                            &[]
                                        }),
                                        state,
                                        turn_ptr,
                                        lifecycle,
                                        id,
                                        exchange,
                                        response,
                                        application,
                                        date,
                                        gzip,
                                        quota,
                                        destination,
                                        consumed,
                                        discard,
                                    )
                                };
                            }
                            ControlFlow::Break(value) => {
                                let mut value = mem::ManuallyDrop::new(value);
                                let value: slot::Occupied<
                                    '_,
                                    <Request::Body as body::Codec<'d>>::Output<(), ()>,
                                > = unsafe {
                                    slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *value).cast())
                                        .assume_init()
                                };
                                return unsafe {
                                    sealed::Finish::<
                                        'input,
                                        'cursor,
                                        'fresh,
                                        'env,
                                        'd,
                                        FRESH,
                                        POLLED,
                                        REPEAT,
                                        Q,
                                        FAMILY,
                                        CONNECT,
                                        OP,
                                        D,
                                        ID,
                                        W,
                                        L,
                                        O,
                                        <Request::Body as body::Codec<'d>>::Output<(), ()>,
                                        _,
                                        _,
                                        _,
                                    >::finish(
                                        native,
                                        source,
                                        value,
                                        input_ptr,
                                        D::wire(if FRESH && REPEAT {
                                            view.as_slice()
                                        } else {
                                            &[]
                                        }),
                                        state,
                                        turn_ptr,
                                        lifecycle,
                                        id,
                                        exchange,
                                        response,
                                        application,
                                        date,
                                        gzip,
                                        quota,
                                        destination,
                                        consumed,
                                        discard,
                                    )
                                };
                            }
                        }
                    }
                    let track = match body::admit::Plan::new(
                        <Request::Body as body::Buffer<'d>>::INTAKE.retention(),
                        maximum,
                        body::admit::Length::Unknown,
                    )
                    .try_admit(maximum, len)
                    {
                        Ok(track) => track,
                        Err(error) => {
                            break 'value Rejection::Failed(Failure::Admission(error));
                        }
                    };
                    let destination = match reserve.reserve(&quota) {
                        Ok(permit) => A::from(permit),
                        Err(reason) => {
                            drop(pages);
                            drop(source);
                            return ControlFlow::Break(unsafe {
                                turn.reject_request(
                                    state,
                                    input,
                                    lifecycle,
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
                        <<Request::Body as body::Buffer<'d>>::Ingress as body::ingress::Ingress<
                            'd,
                            Request::Body,
                        >>::complete(pages, scan, track.len())
                    } {
                        Ok(value) => value,
                        Err(rejected) => {
                            let (pages, error) = rejected.into_parts();
                            let source = O::release(source.into_inner());
                            drop(pages);
                            if POLLED {
                                drop(source);
                                lifecycle.reject(exchange);
                                lifecycle.diagnostic(&error);
                                *turn.deferred_action = Some(
                                    Failure::Route(
                                        <Request::Body as body::Buffer<'d>>::reject_buffered(
                                            &error,
                                        ),
                                    )
                                    .body(),
                                );
                            } else {
                                lifecycle.reject(exchange);
                                lifecycle.diagnostic(&error);
                                *turn.deferred_action = Some(
                                    Failure::Route(
                                        <Request::Body as body::Buffer<'d>>::reject_buffered(
                                            &error,
                                        ),
                                    )
                                    .body(),
                                );
                                drop(source);
                            }
                            native.get_mut().truncate(turn.checkpoint);
                            turn.capture = Default::default();
                            drop(destination);
                            return ControlFlow::Break(unsafe {
                                turn.idle(state, input, native, lifecycle, id)
                            });
                        }
                    };
                    return unsafe {
                        sealed::Finish::<
                            'input,
                            'cursor,
                            'fresh,
                            'env,
                            'd,
                            FRESH,
                            POLLED,
                            REPEAT,
                            Q,
                            FAMILY,
                            CONNECT,
                            OP,
                            D,
                            ID,
                            W,
                            L,
                            O,
                            <Request::Body as body::Codec<'d>>::Output<(), ()>,
                            _,
                            _,
                            _,
                        >::finish(
                            native,
                            source,
                            value,
                            input_ptr,
                            D::wire(if FRESH && REPEAT {
                                view.as_slice()
                            } else {
                                &[]
                            }),
                            state,
                            turn_ptr,
                            lifecycle,
                            id,
                            exchange,
                            response,
                            application,
                            date,
                            gzip,
                            quota,
                            destination,
                            consumed,
                            discard,
                        )
                    };
                };
                let destination = match reserve.reserve(&quota) {
                    Ok(permit) => A::from(permit),
                    Err(reason) => {
                        drop(source);
                        return ControlFlow::Break(unsafe {
                            turn.reject_request(
                                state,
                                input,
                                lifecycle,
                                id,
                                exchange,
                                (),
                                reason.into(),
                                native,
                            )
                        });
                    }
                };
                let mut value = mem::ManuallyDrop::new(<Request::Body as body::Buffer<'d>>::fresh(
                    borrowed, scan, len,
                ));
                let value: slot::Occupied<'_, <Request::Body as body::Buffer<'d>>::Ready<'_>> = unsafe {
                    slot::raw::Vacant::new(&mut *ptr::from_mut(&mut *value).cast()).assume_init()
                };
                return unsafe {
                    sealed::Finish::<
                        'input,
                        'cursor,
                        'fresh,
                        'env,
                        'd,
                        FRESH,
                        POLLED,
                        REPEAT,
                        Q,
                        FAMILY,
                        CONNECT,
                        OP,
                        D,
                        ID,
                        W,
                        L,
                        O,
                        <Request::Body as body::Buffer<'d>>::Ready<'_>,
                        _,
                        _,
                        _,
                    >::finish(
                        native,
                        source,
                        value,
                        input_ptr,
                        D::wire(if FRESH && REPEAT {
                            view.as_slice()
                        } else {
                            &[]
                        }),
                        state,
                        turn_ptr,
                        lifecycle,
                        id,
                        exchange,
                        response,
                        application,
                        date,
                        gzip,
                        quota,
                        destination,
                        consumed,
                        discard,
                    )
                };
            };
            let source = O::release(source.into_inner());
            return ControlFlow::Break(unsafe {
                turn.reject_request(
                    state, input, lifecycle, id, exchange, source, rejection, native,
                )
            });
        };
        return ControlFlow::Break(unsafe {
            turn.reject_request(
                state, input, lifecycle, id, exchange, source, rejection, native,
            )
        });
    };
    let (input, source) = origin.into_parts();
    ControlFlow::Break(unsafe {
        turn.reject_request(
            state, input, lifecycle, id, exchange, source, rejection, native,
        )
    })
}

/// # Safety
/// The selected root owns the exact input/work layouts and their tags.
pub unsafe fn receive_task<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'env,
    'out,
    'a,
    'w,
    'd,
    const FRESH: bool,
    const EMPTY: bool,
    const BUILD: bool,
    const Q: usize,
    Tag,
    Root,
    Activity,
    Switch,
    ID,
    W,
    Frame,
    M,
    L,
    State,
    R,
    B,
    Line,
    O,
    P,
    A,
    Maker,
    Timer,
>(
    origin: O,
    end: sark_http::h1::field::End,
    mut fields: R::RawHeaders,
    params: R::RawParams,
    framing: sark_http::h1::framing::Admission,
    layout: sark_http::request::Layout,
    response: crate::wire::response::Context,
    request_id: sark_http::request::Id<'d>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    start: usize,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    application: &'env State,
    reserve: P,
    quota: [&mut u32; Q],
    maker: &Maker,
    timer: &Timer,
    maximum: usize,
    limits: &sark_http::h1::chunk::Limit,
    empty: Tag,
    fixed_tag: Tag,
    chunked_tag: Tag,
    fixed_work: B::Work<Tag>,
    chunked_work: B::Work<Tag>,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
    Frame: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity + drive::Activity<A::Key>,
    Switch: crate::switch::Engine<'d>,
    Tag: Copy,
    State: 'env,
    R: sark_core::route::Own<'d>,
    R::Head: crate::wire::head::Storage<R, Line>,
    B: Buffering<'d, R, Codec = R::Codec, Id = sark_http::request::Id<'d>>,
    O: Origin<'input, 'cursor, 'fresh, FRESH, R, R::Head, Line>,
    O::Head: core::borrow::Borrow<QueryInput<R, O::Wire>>,
    P: Reserve<Q, Error = fixed::Body<'static>>,
    A: Destination<dispatch::Never, Id = sark_http::request::Id<'d>> + From<P::Permit>,
    Maker: Copy + FnOnce((R::Input, &'env State, Timer)) -> A::Future,
    Timer: Copy,
{
    use crate::wire::parsing::Rejection;
    use core::task::Poll;
    use sark_core::{body::credit::Evidence as _, route::field::query};
    use sark_http::h1::codec::canned;
    let mut consumed = start;
    let rejection = 'body: {
        let mut proof = lifecycle.body(exchange);
        let framing_body = match admit_body::<EMPTY>(framing.body(), maximum) {
            Ok(body) => body,
            Err(error) => break 'body Rejection::Failed(error),
        };
        proof.head();
        if <<R as sark_core::route::Schema>::Query as query::Fields<R>>::parse_input::<O::Wire>(
            &mut fields,
            core::borrow::Borrow::borrow(origin.head()),
        )
        .is_err()
        {
            break 'body Rejection::Close(canned::BAD_REQUEST);
        }
        let view = origin.input();
        let outcome = unsafe {
            task_input::<FRESH, EMPTY, BUILD, Tag, Root, R, B, Line, _, _>(
                &mut *state,
                turn.ranges,
                turn.chunked,
                view,
                O::loan(origin.source(), view),
                end.wire_len(),
                layout,
                params,
                fields,
                response,
                exchange,
                request_id,
                framing_body,
                maximum,
                limits,
                empty,
                fixed_tag,
                chunked_tag,
                fixed_work,
                chunked_work,
                &mut consumed,
                proof,
            )
        };
        match outcome {
            Err(error) => break 'body error,
            Ok(Poll::Pending) => {
                let (input, source) = origin.into_parts();
                input.consume_max(usize::MAX);
                drop(source);
                turn.capture = Default::default();
                return ControlFlow::Break(if framing.expectation().is_continue() {
                    native.get_mut().truncate(turn.checkpoint);
                    turn.interim(input, native, lifecycle, id)
                } else {
                    unsafe { turn.idle(state, input, native, lifecycle, id) }
                });
            }
            Ok(Poll::Ready(value)) => {
                let (input, source) = origin.into_parts();
                return unsafe {
                    install_task::<
                        true,
                        true,
                        Q,
                        Root,
                        Activity,
                        Switch,
                        ID,
                        W,
                        Frame,
                        M,
                        L,
                        State,
                        _,
                        _,
                        Timer,
                        Maker,
                        P,
                        A,
                    >(
                        state,
                        turn,
                        input,
                        lifecycle,
                        reserve,
                        quota,
                        source,
                        exchange,
                        request_id,
                        response,
                        consumed,
                        value,
                        maker,
                        application,
                        timer,
                        native,
                    )
                };
            }
        }
    };
    let (input, source) = origin.into_parts();
    ControlFlow::Break(unsafe {
        turn.reject_request(
            state, input, lifecycle, id, exchange, source, rejection, native,
        )
    })
}

/// # Safety
/// State owns this route's current fields; the origin remains its original input.
pub unsafe fn receive_upgrade<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'env,
    'out,
    'a,
    'w,
    'd,
    const FRESH: bool,
    const FAMILY: usize,
    Root,
    Activity,
    Switch,
    ID,
    W,
    Frame,
    M,
    L,
    R,
    State,
    Factory,
    O,
>(
    origin: O,
    end: sark_http::h1::field::End,
    mut fields: <DuplexRequest<'env, R, State> as sark_http::request::Fields>::RawHeaders,
    params: <DuplexRequest<'env, R, State> as sark_core::route::Schema>::RawParams,
    layout: sark_http::request::Layout,
    response: crate::wire::response::Context,
    protocol: (
        [u8; 28],
        Option<sark_http::request::span::Span>,
        Option<sark_http::request::span::Span>,
    ),
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    start: usize,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    application: &'env State,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
>
where
    'd: 'a + 'w + 'env,
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Root: drive::Request,
    Activity: drive::Activity,
    Frame: data::raw::Payload<'d>,
    M: exec::Mode,
    R: sark_core::duplex::Route<'env, State>,
    R::Session: sark_core::duplex::Session<'d> + sark_ws::server::Upgrade,
    for<'value, 'frame> DuplexRequest<'env, R, State>: sark_core::route::Project<
            'd,
            &'value mut <DuplexCodec<'env, R, State> as body::Buffer<'d>>::Ready<'frame>,
        >,
    DuplexHead<'env, R, State>: sark_core::request::raw::Read<DuplexRequest<'env, R, State>>,
    O: Origin<
            'input,
            'cursor,
            'fresh,
            FRESH,
            DuplexRequest<'env, R, State>,
            sark_core::request::raw::Wire,
            crate::wire::head::Source,
        >,
    O::Head: core::borrow::Borrow<sark_http::h1::head::line::Request<O::Wire>>,
    Factory: sark_core::duplex::Construct<R::Session, FAMILY>,
    <Factory as sark_core::duplex::Construct<R::Session, FAMILY>>::Output:
        sark_core::duplex::Session<'d>,
    Switch: crate::switch::Engine<
            'd,
            Raw = sark_core::duplex::machine::Machine<
                'd,
                <Factory as sark_core::duplex::Construct<R::Session, FAMILY>>::Output,
            >,
        >,
{
    use crate::wire::{Failure, parsing::Rejection};
    use sark_core::{
        body::{self, credit::Evidence as _},
        request::raw,
        route,
    };
    use sark_http::h1::codec::canned;
    let consumed = start;
    let input = origin.input();
    let request = core::borrow::Borrow::<
        sark_http::h1::head::line::Request<
            <O as Origin<
                'input,
                'cursor,
                'fresh,
                FRESH,
                DuplexRequest<'env, R, State>,
                sark_core::request::raw::Wire,
                crate::wire::head::Source,
            >>::Wire,
        >,
    >::borrow(origin.head());
    let line = request.request();
    let rejection = 'opening: {
        let mut proof = lifecycle.body(exchange);
        proof.head();
        if <<DuplexRequest<'env, R, State> as route::Schema>::Query as
        route::field::query::Fields<DuplexRequest<'env, R, State>>>::parse_line::<<O as Origin<'input, 'cursor, 'fresh, FRESH, DuplexRequest<'env, R, State>, sark_core::request::raw::Wire, crate::wire::head::Source>>::Wire, _>(&mut fields, core::borrow::Borrow::borrow(origin.head())).is_err()
    {
        break 'opening Rejection::Close(canned::BAD_REQUEST);
    }
        drop(proof);
        let projected = match unsafe {
            <raw::Wire as crate::wire::head::Storage<
                DuplexRequest<'env, R, State>,
                crate::wire::head::Source,
            >>::borrowed(
                O::loan(origin.source(), input),
                end.wire_len(),
                layout,
                params,
                fields,
            )
        } {
            Ok(projected) => projected,
            Err(error) => break 'opening Rejection::Failed(error),
        };
        let empty_origin = match <<DuplexRequest<'env, R, State> as route::Schema>::Body as body::Buffer<'d>>::INTAKE.retention() {
            body::admit::Retention::Retained => match input.try_get(consumed..consumed) {
                Ok(bytes) => bytes.as_slice(),
                Err(error) => {
                    break 'opening Rejection::Failed(Failure::Input(
                        crate::wire::InputError::Range(error),
                    ));
                }
            },
            body::admit::Retention::Discarded => &[],
        };
        let raw = 'open: {
            let error = {
                let viewed =
                    <<DuplexRequest<'env, R, State> as route::Schema>::Head as raw::Read<
                        DuplexRequest<'env, R, State>,
                    >>::view(&projected);
                let mut ready =
                    <DuplexCodec<'env, R, State> as body::Buffer<'d>>::empty_at(empty_origin);
                let opened =
                    open_duplex_value::<R, State, &[u8], _>(&viewed, &mut ready, application);
                drop(ready);
                match opened {
                    Ok(raw) => break 'open raw,
                    Err(error) => error,
                }
            };
            drop(projected);
            let (input, source) = origin.into_parts();
            drop(source);
            return ControlFlow::Break(unsafe {
                turn.reject_request(
                    state,
                    input,
                    lifecycle,
                    id,
                    exchange,
                    (),
                    Rejection::Failed(error),
                    native,
                )
            });
        };
        if let Err(error) = unsafe {
            crate::wire::head::open_upgrade(
                &raw,
                native.get_mut().header(),
                protocol,
                request.as_ref(),
                line.target(),
                layout.authority_in(request.as_ref()),
            )
        } {
            drop(raw);
            drop(projected);
            let (input, source) = origin.into_parts();
            drop(source);
            return ControlFlow::Break(unsafe {
                turn.reject_request(state, input, lifecycle, id, exchange, (), error, native)
            });
        }
        let raw =
            sark_core::duplex::machine::Machine::new(<Factory as sark_core::duplex::Construct<
                R::Session,
                FAMILY,
            >>::construct(raw));
        drop(projected);
        let (input, source) = origin.into_parts();
        return ControlFlow::Break(unsafe {
            finish_duplex::<true, true, Root, Activity, Switch, ID, W, Frame, M, L, _>(
                state, turn, input, lifecycle, id, exchange, response, consumed, source, raw,
                native,
            )
        });
    };
    let (input, source) = origin.into_parts();
    ControlFlow::Break(unsafe {
        turn.reject_request(
            state, input, lifecycle, id, exchange, source, rejection, native,
        )
    })
}

type ReceivingHead<Q, H, Line, A> = crate::wire::head::Header<
    <H as crate::wire::head::Storage<Q, Line>>::Source,
    <H as crate::wire::head::Storage<Q, Line>>::Token,
    <Q as sark_http::request::Fields>::RawHeaders,
    A,
    <Q as sark_core::route::Schema>::RawParams,
    sark_http::field::head::Flags,
>;

/// # Safety
/// The selected root owns the route's admitted header and body layouts.
pub unsafe fn receive<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'env,
    'out,
    'a,
    'w,
    'd,
    const NEGOTIATE: bool,
    const OP: usize,
    ID,
    W,
    L,
    D,
>(
    core: Pin<&mut D>,
    request: sark_http::h1::head::line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>,
    params: <D::Schema as sark_core::route::Schema>::RawParams,
    head_tag: D::Tag,
    state: *mut D::Request,
    turn: &mut drive::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    lifecycle: &mut L,
    clock: &crate::server::date::Clock,
    id: conn::Id<'d, ID>,
    application: &'env D::State,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Head<'env, 'd, ID, W, L, OP>,
    sark_http::h1::head::line::Request<&'input mut crate::Cursor<'cursor, 'fresh>>:
        Check<'d, D::State, D::Guard, D::Method>
            + core::borrow::Borrow<D::Input<&'input mut crate::Cursor<'cursor, 'fresh>>>,
    crate::wire::Failure: From<<D::Admission as sark_http::h1::head::Admission>::Error>,
{
    let input = request.owner().view();
    let line = request.request();
    let method = crate::wire::head::method(&line);
    let mut fields = <D::Schema as sark_http::request::Fields>::RawHeaders::default();
    let mut admission = D::Admission::default();
    let mut canonical = sark_http::h1::head::request::Fields::default();
    let mut flags = sark_http::field::head::Flags::default();
    let end = match unsafe {
        read_fresh_head::<NEGOTIATE, D::Tag, D::Request, D::Schema, D::Storage, D::Line, D::Admission>(
            &mut *state,
            head_tag,
            &line,
            input,
            &mut fields,
            &mut admission,
            &mut canonical,
            &mut flags,
            params,
            method,
        )
    } {
        Ok(Some(end)) => end,
        Ok(None) => {
            return ControlFlow::Break(unsafe {
                turn.pause_head(state, request.into_source(), native, lifecycle, id)
            });
        }
        Err(error) => {
            return unsafe {
                reject_head(
                    state,
                    turn,
                    request.into_source(),
                    lifecycle,
                    id,
                    (),
                    error,
                    native,
                )
            };
        }
    };
    unsafe {
        finish_head::<true, OP, ID, W, L, D, _>(
            core,
            request,
            end,
            fields,
            admission,
            canonical,
            params,
            method,
            state,
            turn,
            lifecycle,
            clock,
            id,
            application,
            native,
        )
    }
}

/// # Safety
/// The selected root owns the route's admitted header and body layouts.
pub unsafe fn receive_stored<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'env,
    'out,
    'a,
    'w,
    'd,
    const NEGOTIATE: bool,
    const OP: usize,
    ID,
    W,
    L,
    D,
>(
    core: Pin<&mut D>,
    request: crate::wire::head::Source,
    input: &'input mut crate::Cursor<'cursor, 'fresh>,
    params: <D::Schema as sark_core::route::Schema>::RawParams,
    head_tag: D::Tag,
    state: *mut D::Request,
    turn: &mut drive::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    lifecycle: &mut L,
    clock: &crate::server::date::Clock,
    id: conn::Id<'d, ID>,
    application: &'env D::State,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Head<'env, 'd, ID, W, L, OP>,
    <D::Storage as crate::wire::head::Storage<D::Schema, D::Line>>::Source: Check<'d, D::State, D::Guard, D::Method>
        + core::borrow::Borrow<D::Input<crate::wire::recv::Buffer>>,
    crate::wire::Failure: From<<D::Admission as sark_http::h1::head::Admission>::Error>,
{
    use sark_http::h1::{field, head};
    let length = request.as_ref().len();
    if length > <D::Admission as head::Admission>::MAX_BYTES.min(head::MAX_BYTES) {
        drop(request);
        return unsafe {
            reject_head(
                state,
                turn,
                input,
                lifecycle,
                id,
                (),
                head::Error::<
                    <D::Schema as sark_http::request::Fields>::Error,
                    <D::Admission as head::Admission>::Error,
                >::Length {
                    len: length,
                },
                native,
            )
        };
    }
    let line = request.request();
    let method = crate::wire::head::method(&line);
    let cursor = match field::Cursor::after(&line, 128) {
        Ok(cursor) => cursor,
        Err(error) => {
            drop(request);
            return unsafe {
                reject_head(
                    state,
                    turn,
                    input,
                    lifecycle,
                    id,
                    (),
                    head::Error::<
                        <D::Schema as sark_http::request::Fields>::Error,
                        <D::Admission as head::Admission>::Error,
                    >::Syntax(error),
                    native,
                )
            };
        }
    };
    let mut header = ReceivingHead::<D::Schema, D::Storage, D::Line, D::Admission> {
        source: request.into(),
        token: Default::default(),
        raw: Default::default(),
        admission: Default::default(),
        canonical: Default::default(),
        flags: Default::default(),
        cursor,
        params,
        method,
    };
    let base = header.cursor.next();
    let end = match <D::Storage as crate::wire::head::Storage<D::Schema, D::Line>>::resume::<
        D::Admission,
        NEGOTIATE,
    >(&mut header, input.as_ref(), base)
    {
        Err(error) => {
            drop(header);
            return unsafe { reject_head(state, turn, input, lifecycle, id, (), error, native) };
        }
        Ok(None) => {
            let selected = state
                .cast::<Value<D::Tag, ReceivingHead<D::Schema, D::Storage, D::Line, D::Admission>>>(
                );
            unsafe {
                ptr::addr_of_mut!((*selected).value).write(header);
                ptr::addr_of_mut!((*selected).tag).write(head_tag);
            }
            return ControlFlow::Break(unsafe {
                turn.pause_head(state, input, native, lifecycle, id)
            });
        }
        Ok(Some(end)) => {
            input.consume_max(end.wire_len().get() as usize - base);
            end
        }
    };
    let crate::wire::head::Header {
        source,
        token,
        raw: fields,
        admission,
        canonical,
        params,
        method,
        ..
    } = header;
    drop(token);
    unsafe {
        finish_head::<false, OP, ID, W, L, D, _>(
            core,
            (source, input),
            end,
            fields,
            admission,
            canonical,
            params,
            method,
            state,
            turn,
            lifecycle,
            clock,
            id,
            application,
            native,
        )
    }
}

/// # Safety
/// The selected root owns the route's admitted header and body layouts.
pub unsafe fn resume<
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'env,
    'out,
    'a,
    'w,
    'd,
    const NEGOTIATE: bool,
    const OP: usize,
    ID,
    W,
    L,
    D,
>(
    core: Pin<&mut D>,
    input: &'input mut crate::Cursor<'cursor, 'fresh>,
    empty: D::Tag,
    state: *mut D::Request,
    turn: &mut drive::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    lifecycle: &mut L,
    clock: &crate::server::date::Clock,
    id: conn::Id<'d, ID>,
    application: &'env D::State,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: Head<'env, 'd, ID, W, L, OP>,
    <D::Storage as crate::wire::head::Storage<D::Schema, D::Line>>::Source: Check<'d, D::State, D::Guard, D::Method>
        + core::borrow::Borrow<D::Input<crate::wire::recv::Buffer>>,
    crate::wire::Failure: From<<D::Admission as sark_http::h1::head::Admission>::Error>,
{
    let selected =
        state.cast::<Value<D::Tag, ReceivingHead<D::Schema, D::Storage, D::Line, D::Admission>>>();
    let header = unsafe { &mut *ptr::addr_of_mut!((*selected).value) };
    let base = header.cursor.next();
    let end = match <D::Storage as crate::wire::head::Storage<D::Schema, D::Line>>::resume::<
        D::Admission,
        NEGOTIATE,
    >(header, input.as_ref(), base)
    {
        Err(error) => {
            unsafe {
                ptr::addr_of_mut!((*selected).tag).write(empty);
                ptr::drop_in_place(header);
            }
            return unsafe { reject_head(state, turn, input, lifecycle, id, (), error, native) };
        }
        Ok(None) => {
            return ControlFlow::Break(unsafe {
                turn.pause_head(state, input, native, lifecycle, id)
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
    let crate::wire::head::Header {
        source,
        token,
        raw: fields,
        admission,
        canonical,
        params,
        method,
        ..
    } = unsafe { ptr::read(header) };
    drop(token);
    unsafe {
        finish_head::<false, OP, ID, W, L, D, _>(
            core,
            (source, input),
            end,
            fields,
            admission,
            canonical,
            params,
            method,
            state,
            turn,
            lifecycle,
            clock,
            id,
            application,
            native,
        )
    }
}

/// # Safety
/// Selected is this root's sole initialized input product; terminal loans end before root reuse.
pub unsafe fn resume_response<
    'env,
    'out,
    'a,
    'w,
    'd,
    const POLLED: bool,
    const Q: usize,
    B,
    Parser,
    E,
    Tag,
    Root,
    Activity,
    Switch,
    ID,
    W,
    Frame,
    M,
    L,
    R,
    State,
    Zip,
    P,
    A,
>(
    selected: slot::Occupied<
        '_,
        BufferedInput<'d, Tag, Schema<R, State>, conn::Id<'d, ID>, B, Parser>,
    >,
    progress: Result<Option<crate::wire::body::fixed::Complete>, E>,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    application: &'env State,
    gzip: &mut Zip,
    clock: &crate::server::date::Clock,
    reserve: P,
    quota: [&mut u32; Q],
    empty: Tag,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'd,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
    Root: drive::Request,
    Activity: drive::Activity + drive::Activity<A::Key>,
    Switch: crate::switch::Engine<'d>,
    Frame: data::raw::Payload<'d>,
    M: exec::Mode,
    B: body::admit::Extent,
    E: From<body::ingress::Error>,
    crate::wire::Failure: From<E>,
    Tag: Copy,
    R: sark_core::manifold::Route<State> + crate::route::PolicyOf,
    Codec<R, State>: body::Buffer<'d>,
    Zip: sark_http::payload::compress::Compression,
    P: Reserve<Q>,
    A: Destination<R::Stream<'d>> + From<P::Permit>,
    L::Response: Capture<A::Capture>,
    for<'value> R: sark_core::manifold::Invoke<
            'd,
            State,
            &'value mut <Codec<R, State> as body::Codec<'d>>::Output<(), ()>,
        >,
{
    use core::{borrow::Borrow, ptr};
    use sark_core::{body, life};
    let mut storage = selected.into_uninit();
    let exchange = unsafe { (*storage.get_mut().as_mut_ptr()).exchange };
    let Some(complete) = (unsafe {
        resume_parts::<Tag, B, Parser, E, Schema<R, State>, _, _>(
            &mut storage,
            progress,
            input,
            turn.ranges,
            turn.deferred_action,
            &mut turn.body_progress,
            lifecycle,
            exchange,
            empty,
        )
    }) else {
        drop(storage);
        return ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) });
    };
    let response = unsafe { (*storage.get_mut().as_mut_ptr()).response };
    let stamp = if matches!(R::POLICY.date, sark_http::h1::head::response::Date::Include) {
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
        complete_parts::<Tag, B, Parser, Schema<R, State>, ID, W, Frame, M, L>(
            storage,
            complete.body_len,
            lifecycle,
            exchange,
            empty,
            turn.deferred_action,
            turn.checkpoint,
            &mut turn.capture,
            &mut native,
        )
    }) else {
        return ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) });
    };
    let head: o3::mem::slot::Occupied<'_, HeadData<Schema<R, State>, o3::buffer::storage::Shared>> = unsafe {
        o3::mem::slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).fields).cast())
            .assume_init()
    };
    let destination = match reserve.reserve(&quota) {
        Ok(permit) => A::from(permit),
        Err(reason) => {
            drop(body);
            drop(head);
            drive::reject::<_, _, false>(lifecycle, exchange, reason.into(), turn.deferred_action);
            native.get_mut().truncate(turn.checkpoint);
            turn.capture = Default::default();
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) });
        }
    };
    let mut value = match body::flow::raw::complete::<Codec<R, State>, (), ()>(body) {
        Ok(value) => value,
        Err(rejected) => {
            let (body, error) = rejected.into_parts();
            if POLLED {
                drop(body);
                drop(head);
                exchange.retire(lifecycle, life::Outcome::Rejected);
                lifecycle.diagnostic(&error);
                *turn.deferred_action = Some(
                    crate::wire::Failure::Route(
                        <Codec<R, State> as body::Buffer<'d>>::reject_buffered(&error),
                    )
                    .body(),
                );
            } else {
                exchange.retire(lifecycle, life::Outcome::Rejected);
                lifecycle.diagnostic(&error);
                *turn.deferred_action = Some(
                    crate::wire::Failure::Route(
                        <Codec<R, State> as body::Buffer<'d>>::reject_buffered(&error),
                    )
                    .body(),
                );
                drop(body);
                drop(head);
            }
            native.get_mut().truncate(turn.checkpoint);
            turn.capture = Default::default();
            drop(destination);
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) });
        }
    };
    let mut consumed = complete.consumed;
    let completion =
        write_response::<false, false, POLLED, false, ID, W, L, Frame, M, R, State, _, Zip, A, _>(
            Borrow::borrow(&head),
            core::borrow::BorrowMut::borrow_mut(&mut value),
            application,
            date,
            response,
            gzip,
            &[],
            &mut consumed,
            &mut turn.remaining,
            turn.minimum,
            turn.checkpoint,
            lifecycle,
            exchange,
            turn.deferred_action,
            &mut turn.capture,
            destination,
            native,
        );
    drop(value);
    unsafe {
        publish_response::<
            false,
            POLLED,
            Q,
            ID,
            W,
            L,
            Root,
            Activity,
            Switch,
            Frame,
            M,
            A::Key,
            A::Member,
            _,
        >(
            completion, quota, state, turn, input, lifecycle, id, exchange, response, consumed, 0,
            head,
        )
    }
}

/// # Safety
/// Selected owns the exact current input product and every residual field until final consumption.
pub unsafe fn resume_connect<
    'env,
    'out,
    'a,
    'w,
    'd,
    const FAMILY: usize,
    B,
    Parser,
    E,
    Tag,
    Root,
    Activity,
    Switch,
    ID,
    W,
    Frame,
    M,
    L,
    R,
    State,
    Factory,
>(
    selected: slot::Occupied<
        '_,
        BufferedInput<'d, Tag, DuplexRequest<'env, R, State>, conn::Id<'d, ID>, B, Parser>,
    >,
    progress: Result<Option<crate::wire::body::fixed::Complete>, E>,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    application: &'env State,
    empty: Tag,
    mut native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Frame>, L::TransportTag, M>,
>
where
    'd: 'a + 'w + 'env,
    ID: Identity,
    W: wire::Spec + 'd,
    L: crate::server::deadline::Mode<'d, ID, TransportTag: 'd>,
    Root: drive::Request,
    Activity: drive::Activity,
    Frame: data::raw::Payload<'d>,
    M: exec::Mode,
    B: body::admit::Extent,
    E: From<body::ingress::Error>,
    crate::wire::Failure: From<E>,
    Tag: Copy,
    R: sark_core::duplex::Route<'env, State>,
    R::Session: sark_core::duplex::Session<'d>,
    DuplexCodec<'env, R, State>: body::Buffer<'d>,
    for<'value> DuplexRequest<'env, R, State>: sark_core::route::Project<
            'd,
            &'value mut <DuplexCodec<'env, R, State> as body::Codec<'d>>::Output<(), ()>,
        >,
    Factory: sark_core::duplex::Construct<R::Session, FAMILY>,
    <Factory as sark_core::duplex::Construct<R::Session, FAMILY>>::Output:
        sark_core::duplex::Session<'d>,
    Switch: crate::switch::Engine<
            'd,
            Raw = sark_core::duplex::machine::Machine<
                'd,
                <Factory as sark_core::duplex::Construct<R::Session, FAMILY>>::Output,
            >,
        >,
{
    use core::{borrow::Borrow, ptr};
    use sark_core::{body, life};
    let mut storage = selected.into_uninit();
    let exchange = unsafe { (*storage.get_mut().as_mut_ptr()).exchange };
    let Some(complete) = (unsafe {
        resume_parts::<Tag, B, Parser, E, DuplexRequest<'env, R, State>, _, _>(
            &mut storage,
            progress,
            input,
            turn.ranges,
            turn.deferred_action,
            &mut turn.body_progress,
            lifecycle,
            exchange,
            empty,
        )
    }) else {
        drop(storage);
        return ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) });
    };
    let response = unsafe { (*storage.get_mut().as_mut_ptr()).response };
    let selected = storage.get_mut().as_mut_ptr();
    let Some(body) = (unsafe {
        complete_parts::<Tag, B, Parser, DuplexRequest<'env, R, State>, ID, W, Frame, M, L>(
            storage,
            complete.body_len,
            lifecycle,
            exchange,
            empty,
            turn.deferred_action,
            turn.checkpoint,
            &mut turn.capture,
            &mut native,
        )
    }) else {
        return ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) });
    };
    let head: o3::mem::slot::Occupied<
        '_,
        HeadData<DuplexRequest<'env, R, State>, o3::buffer::storage::Shared>,
    > = unsafe {
        o3::mem::slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*selected).fields).cast())
            .assume_init()
    };

    let mut value = match body::flow::raw::complete::<DuplexCodec<'env, R, State>, (), ()>(body) {
        Ok(value) => value,
        Err(rejected) => {
            let (body, error) = rejected.into_parts();

            drop(body);
            drop(head);
            exchange.retire(lifecycle, life::Outcome::Rejected);
            lifecycle.diagnostic(&error);
            *turn.deferred_action = Some(
                crate::wire::Failure::Route(
                    <DuplexCodec<'env, R, State> as body::Buffer<'d>>::reject_buffered(&error),
                )
                .body(),
            );

            native.get_mut().truncate(turn.checkpoint);
            turn.capture = Default::default();

            return ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, id) });
        }
    };
    let consumed = complete.consumed;
    let completion = open_duplex_value::<R, State, o3::buffer::storage::Shared, _>(
        Borrow::borrow(&head),
        core::borrow::BorrowMut::borrow_mut(&mut value),
        application,
    );
    drop(value);
    unsafe {
        publish_connect::<
            false,
            FAMILY,
            ID,
            W,
            L,
            Root,
            Activity,
            Switch,
            Frame,
            M,
            R::Session,
            Factory,
            _,
        >(
            completion, state, turn, input, lifecycle, id, exchange, response, consumed, head,
            native,
        )
    }
}

type TaskInput<'d, Tag, R, K, B, Frame> = Input<
    Tag, <R as sark_core::route::Own<'d>>::Fields, crate::wire::response::Context,
    sark_core::life::exchange::Id<K, u64>, sark_http::request::Id<'d>,
    body::credit::raw::Account,
    body::Body::<'d,<R as sark_core::route::Own<'d>>::Codec,(),(),body::admit::Open,<<<R as sark_core::route::Own<'d>>::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Credit,B>,
    <<<R as sark_core::route::Own<'d>>::Codec as body::Codec<'d>>::Buffer
        as body::Buffer<'d>>::Ingress, Frame,
>;

type TaskFinished<'d, Tag, R, K> = Input<
    Tag,
    <R as sark_core::route::Own<'d>>::Fields,
    crate::wire::response::Context,
    sark_core::life::exchange::Id<K, u64>,
    sark_http::request::Id<'d>,
    body::credit::raw::Account,
    body::Body<'d, <R as sark_core::route::Own<'d>>::Codec, (), (), body::admit::Finished>,
    (),
    (),
>;

unsafe fn install_task<
    'env,
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    const HEAD: bool,
    const ADVANCE: bool,
    const Q: usize,
    Root,
    Activity,
    Switch,
    ID,
    W,
    B,
    M,
    L,
    State,
    Input,
    Source,
    Timer,
    Maker,
    P,
    A,
>(
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    lifecycle: &mut L,
    pool: P,
    mut quota: [&mut u32; Q],
    source: Source,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    id: sark_http::request::Id<'d>,
    response: crate::wire::response::Context,
    consumed: usize,
    request: Input,
    maker: &Maker,
    application: &'env State,
    timer: &Timer,
    native: drive::Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    drive::Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
>
where
    Root: drive::Request,
    Switch: crate::switch::Engine<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Activity: drive::Activity + drive::Activity<A::Key>,
    Maker: Copy + FnOnce((Input, &'env State, Timer)) -> A::Future,
    Timer: Copy,
    P: Reserve<Q, Error = fixed::Body<'static>>,
    A: Destination<dispatch::Never, Id = sark_http::request::Id<'d>> + From<P::Permit>,
{
    const {
        assert!(Q <= 1);
    }
    let admitted = match Reserve::reserve(pool, &quota) {
        Ok(admitted) => admitted,
        Err(reason) => {
            drop(request);
            if HEAD {
                turn.ranges.clear();
                lifecycle.reject(exchange);
                *turn.deferred_action = Some(reason);
                turn.capture = Default::default();
            } else {
                exchange.retire(lifecycle, life::Outcome::Rejected);
                turn.capture = Default::default();
                *turn.deferred_action = Some(reason);
            }
            drop(source);
            return ControlFlow::Break(unsafe {
                turn.idle(state, input, native, lifecycle, exchange.connection())
            });
        }
    };
    let future = (*maker)((request, application, *timer));
    let (key, member) = A::from(admitted).start(future, id, response);
    for credit in &mut quota {
        **credit -= 1;
    }
    <Activity as drive::Activity<_>>::park(turn.active, key);
    if HEAD {
        lifecycle.observe(life::Event::InputFinished(exchange));
    }
    lifecycle.observe(life::Event::TaskAdmitted(exchange));
    if ADVANCE {
        input.consume_max(consumed);
        turn.ranges.clear();
    }
    turn.connection = turn.connection.join(response.connection());
    turn.capture = Default::default();
    drop(source);
    drop(member);
    ControlFlow::Break(unsafe { turn.idle(state, input, native, lifecycle, exchange.connection()) })
}

/// # Safety
/// The payload and head facts were admitted from this same input prefix.
unsafe fn buffer_task<'head, 'input, 'ranges, 'pages, 'd, const FRESH: bool, R, Line, B>(
    input: crate::View<'input>,
    head: <R::Head as crate::wire::head::Storage<R, Line>>::Loan<'head>,
    head_len: core::num::NonZero<u32>,
    layout: sark_http::request::Layout,
    params: R::RawParams,
    raw: R::RawHeaders,
    id: sark_http::request::Id<'d>,
    start: usize,
    consumed: usize,
    track: body::admit::Track<body::admit::Finished, B>,
    received: crate::wire::body::Payload<'ranges, 'pages, 'd, R::Codec>,
    scan: <<R::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Scan,
) -> Result<R::Input, crate::wire::parsing::Rejection<'d>>
where
    R: sark_core::route::Own<'d>,
    R::Head: crate::wire::head::Storage<R, Line>,
    B: body::admit::Extent,
{
    use crate::wire::{Failure, body::Payload, parsing::Rejection};
    use sark_core::body;
    let len = received.len();
    if matches!(
        received,
        Payload::Empty | Payload::Inline(_) | Payload::Chunked(_) | Payload::Discarded(_)
    ) && (len == 0 || track.retention() == body::admit::Retention::Discarded)
        && let Some(ready) = R::empty_task()
    {
        unsafe {
            <R::Head as crate::wire::head::Storage<R, Line>>::borrowed(
                head, head_len, layout, params, raw,
            )
        }?;
        return Ok(ready.into());
    }
    let (owner, source) = match (received, track.retention()) {
        (Payload::Inline(_), body::admit::Retention::Retained) => {
            if FRESH {
                <R::Head as crate::wire::head::Storage<R, Line>>::retain_inline(
                    input, start, consumed,
                )?
            } else {
                let hold = input.try_retain_prefix(consumed).map_err(Failure::Input)?;
                let owner =
                    <R::Head as crate::wire::head::Storage<R, Line>>::retain(head, head_len)?;
                (
                    owner,
                    o3::buffer::segments::raw::Data::new(o3::buffer::storage::Shared::<
                        o3::buffer::resident::State<'_>,
                    >::from(hold)),
                )
            }
        }
        (Payload::Chunked(chunks), body::admit::Retention::Retained) => {
            let hold = input.try_retain_prefix(consumed).map_err(Failure::Input)?;
            let ranges =
                unsafe { o3::buffer::hold::raw::Set::from_parts(&hold, chunks.into_ranges(), len) };
            let source = ranges.try_retain().map_err(Failure::View)?;
            let owner = if FRESH {
                <R::Head as crate::wire::head::Storage<R, Line>>::shared(&hold, head_len)
            } else {
                <R::Head as crate::wire::head::Storage<R, Line>>::retain(head, head_len)
            }?;
            (owner, source)
        }
        (Payload::Streamed(pages), _) => {
            let owner = <R::Head as crate::wire::head::Storage<R, Line>>::retain(head, head_len)?;
            let head = unsafe {
                <R::Head as crate::wire::head::Storage<R, Line>>::owned(owner, layout, params, raw)
            }?;
            let body = match unsafe {
                <<<R::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::Ingress as body::ingress::Ingress<
                    'd,
                    <R::Codec as body::Codec<'d>>::Buffer,
                >>::into_body::<_>(pages, track, scan)
            } {
                Ok(body) => body,
                Err(rejected) => {
                    let (pages, error) = rejected.into_parts();
                    drop(head);
                    drop(pages);
                    return Err(Rejection::Failed(Failure::Bind(
                        sark_core::request::BindError::Body(error),
                    )));
                }
            };
            return Ok(R::buffered(head, id, body));
        }
        (Payload::Empty | Payload::Inline(_) | Payload::Chunked(_) | Payload::Discarded(_), _) => {
            let owner = <R::Head as crate::wire::head::Storage<R, Line>>::retain(head, head_len)?;
            let head = unsafe {
                <R::Head as crate::wire::head::Storage<R, Line>>::owned(owner, layout, params, raw)
            }?;
            let body =
                body::try_empty::<<R::Codec as body::Codec<'d>>::Buffer, (), (), _>(track, scan)
                    .map_err(|rejected| {
                        Failure::Bind(sark_core::request::BindError::Body(rejected.discard()))
                    })?;
            return Ok(R::buffered(head, id, body));
        }
    };
    let head = unsafe {
        <R::Head as crate::wire::head::Storage<R, Line>>::owned(owner, layout, params, raw)
    }?;
    let body = match source {
        Some(source) => {
            body::try_new::<<R::Codec as body::Codec<'d>>::Buffer, (), (), _>(track, source)
                .map_err(|rejected| rejected.discard())
        }
        None => body::try_empty::<<R::Codec as body::Codec<'d>>::Buffer, (), (), _>(track, scan)
            .map_err(|rejected| rejected.discard()),
    }
    .map_err(|error| Failure::Bind(sark_core::request::BindError::Body(error)))?;
    Ok(R::buffered(head, id, body))
}

/// # Safety
/// P names this route's exact Input layout; received head facts belong to this input.
unsafe fn task_input<
    'root,
    'ranges,
    'head,
    'input,
    'd: 'root,
    const FRESH: bool,
    const EMPTY: bool,
    const BUILD: bool,
    Tag: Copy,
    Root,
    R,
    P,
    Line,
    K: Copy,
    E,
>(
    state: &'root mut Root,
    ranges: &mut body::ingress::Ranges,
    chunked: &'ranges mut crate::wire::body::chunked::Chunked,
    input: crate::View<'input>,
    head: <R::Head as crate::wire::head::Storage<R, Line>>::Loan<'head>,
    head_len: core::num::NonZero<u32>,
    layout: sark_http::request::Layout,
    params: R::RawParams,
    raw: R::RawHeaders,
    response: crate::wire::response::Context,
    exchange: sark_core::life::exchange::Id<K, u64>,
    id: sark_http::request::Id<'d>,
    framing: sark_http::h1::framing::RequestBody<body::admit::Bound<core::num::NonZero<usize>>>,
    maximum: usize,
    limits: &sark_http::h1::chunk::Limit,
    empty: Tag,
    fixed_tag: Tag,
    chunked_tag: Tag,
    fixed_work: P::Work<Tag>,
    chunked_work: P::Work<Tag>,
    consumed: &mut usize,
    mut proof: E,
) -> Result<core::task::Poll<R::Input>, crate::wire::parsing::Rejection<'d>>
where
    R: sark_core::route::Own<'d>,
    P: Buffering<'d, R, Codec = R::Codec, Id = sark_http::request::Id<'d>>,
    R::Head: crate::wire::head::Storage<R, Line>,
    E: body::credit::Evidence,
{
    use crate::wire::Failure;
    use core::task::Poll;
    use sark_core::body;
    if EMPTY {
        let request = match R::empty_task() {
            Some(ready) => {
                unsafe {
                    <R::Head as crate::wire::head::Storage<R, Line>>::borrowed(
                        head, head_len, layout, params, raw,
                    )
                }?;
                ready.into()
            }
            None => {
                let track = body::admit::Plan::new(
                    <<R::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::INTAKE.retention(),
                    maximum,
                    body::admit::Length::Known(0),
                )
                .try_admit(maximum, 0)
                .map_err(Failure::Admission)?;
                let owner =
                    <R::Head as crate::wire::head::Storage<R, Line>>::retain(head, head_len)?;
                let head = unsafe {
                    <R::Head as crate::wire::head::Storage<R, Line>>::owned(
                        owner, layout, params, raw,
                    )
                }?;
                let body = body::try_empty::<<R::Codec as body::Codec<'d>>::Buffer, (), (), _>(
                    track,
                    Default::default(),
                )
                .map_err(|rejected| {
                    Failure::Bind(sark_core::request::BindError::Body(rejected.discard()))
                })?;
                R::buffered(head, id, body)
            }
        };
        drop(proof);
        return Ok(Poll::Ready(request));
    }
    let start = *consumed;
    let mut scan = Default::default();
    let Some((used, received)) = (unsafe {
        receive_buffered::<true, BUILD, Tag, Root, R, P, Line, K, _>(
            state,
            ranges,
            chunked,
            input,
            head,
            head_len,
            layout,
            params,
            raw,
            response,
            exchange,
            id,
            start,
            framing,
            maximum,
            limits,
            &mut scan,
            empty,
            fixed_tag,
            chunked_tag,
            fixed_work,
            chunked_work,
            &mut proof,
        )
    })?
    else {
        return Ok(Poll::Pending);
    };
    let request = match &received {
        crate::wire::body::Payload::Inline(bound) => {
            let track = bound.complete(
                <<R::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::INTAKE.retention(),
            );
            unsafe {
                buffer_task::<FRESH, R, Line, _>(
                    input, head, head_len, layout, params, raw, id, start, used, track, received,
                    scan,
                )
            }?
        }
        _ => {
            let track = match body::admit::Plan::new(
                <<R::Codec as body::Codec<'d>>::Buffer as body::Buffer<'d>>::INTAKE.retention(),
                maximum,
                received.length(),
            )
            .try_admit(maximum, received.len())
            {
                Ok(track) => track,
                Err(error) => {
                    drop(received);
                    return Err(Failure::Admission(error).into());
                }
            };
            unsafe {
                buffer_task::<FRESH, R, Line, _>(
                    input, head, head_len, layout, params, raw, id, start, used, track, received,
                    scan,
                )
            }?
        }
    };
    drop(proof);
    *consumed = used;
    Ok(Poll::Ready(request))
}

pub unsafe fn work_task<
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    Tag: Copy,
    R,
    B,
    Frame,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
>(
    selected: slot::Occupied<'_, TaskInput<'d, Tag, R, conn::Id<'d, ID>, B, Frame>>,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    empty: Tag,
    input_tag: Tag,
    lifecycle: &mut L,
    native: Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    R: sark_core::route::Own<'d>,
    B: body::admit::Extent,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Switch: crate::switch::Engine<'d>,
    Root: drive::Request,
    Activity: drive::Activity,
    L: sark_core::life::sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    use core::{ptr, task::Poll};
    use sark_core::body;
    let mut selected = mem::ManuallyDrop::new(selected.into_uninit());
    let selected = selected.get_mut().as_mut_ptr();
    let Input {
        tag,
        fields,
        body,
        account,
        exchange,
        ingress,
        ..
    } = unsafe { &mut *selected };
    let exchange = *exchange;
    let outcome = account.scope(|mut ledger| {
        let mut event = lifecycle.body(exchange);
        let loan = unsafe { ledger.bind_mut(&mut *body) };
        match body::Body::step_open(
            loan,
            &mut ledger,
            &mut event,
            body::DEFAULT_BUILD_STEP_BUDGET,
        ) {
            Poll::Pending => Ok(Poll::Pending),
            Poll::Ready(Ok(())) => {
                *tag = input_tag;
                Ok(Poll::Ready(()))
            }
            Poll::Ready(Err(error)) => {
                let reason =
                    crate::wire::Failure::Route(<R::Codec as body::Codec<'d>>::reject(&error))
                        .body();
                *tag = empty;
                let loan = unsafe { ledger.bind_mut(&mut *body).into_slot() };
                let release = body::Body::release(loan);
                unsafe {
                    ptr::drop_in_place(fields);
                }
                let reason = match release.try_abandon(&mut ledger, event) {
                    Ok(()) => reason,
                    Err(error) => crate::wire::Failure::task_credit(error),
                };
                lifecycle.reject(exchange);
                unsafe {
                    ptr::drop_in_place(ingress);
                }
                turn.ranges.clear();
                Err(reason)
            }
        }
    });
    match outcome {
        Err(reason) => {
            *turn.deferred_action = Some(reason);
            ControlFlow::Break(unsafe {
                turn.idle(state, input, native, lifecycle, exchange.connection())
            })
        }
        Ok(Poll::Pending) => ControlFlow::Break(unsafe {
            turn.idle(state, input, native, lifecycle, exchange.connection())
        }),
        Ok(Poll::Ready(())) => {
            if input.as_ref().is_empty() {
                ControlFlow::Break(unsafe {
                    turn.idle(state, input, native, lifecycle, exchange.connection())
                })
            } else {
                ControlFlow::Continue(native)
            }
        }
    }
}
pub unsafe fn finish_task<
    'pool,
    'brand,
    'store,
    'env,
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    const Q: usize,
    const N: usize,
    Tag: Copy,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
    R,
    State,
    Timer,
    Maker,
    Future,
    Flat,
    Domain,
    A,
>(
    selected: slot::Occupied<'_, TaskFinished<'d, Tag, R, conn::Id<'d, ID>>>,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    pool: &'pool mut StreamPool<'brand, 'store, 'd, Flat, Domain, N>,
    quota: [&mut u32; Q],
    maker: &Maker,
    application: &'env State,
    timer: &Timer,
    empty: Tag,
    native: Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    Root: drive::Request,
    Switch: crate::switch::Engine<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    R: sark_core::route::Own<'d>,
    Activity: drive::Activity
        + drive::Activity<dope::core::executor::task::storage::fixed::Id<'brand, 'd, Domain>>,
    Maker: Copy + FnOnce((R::Input, &'env State, Timer)) -> Future,
    Timer: Copy,
    A: Destination<
            dispatch::Never,
            Future = Future,
            Id = sark_http::request::Id<'d>,
            Key = dope::core::executor::task::storage::fixed::Id<'brand, 'd, Domain>,
            Member = slab::raw::Anchored<
                'pool,
                Flat,
                Domain,
                { u32::MAX },
                false,
                1,
                o3::depot::arena::slab::Heap,
            >,
        > + From<StreamAdmit<'pool, 'brand, 'd, Flat, Domain>>,
{
    use core::{ptr, task::Poll};
    use sark_core::{body, life};
    let mut selected = mem::ManuallyDrop::new(selected.into_uninit());
    let selected = selected.get_mut().as_mut_ptr();
    let Input {
        tag,
        fields,
        body,
        account,
        exchange,
        id,
        response,
        ..
    } = unsafe { &mut *selected };
    let exchange = *exchange;
    let outcome = account.scope(|mut ledger| {
        let mut event = lifecycle.body(exchange);
        let loan = unsafe { ledger.bind_mut(&mut *body) };
        let part = match body::Body::step_finished(
            loan,
            &mut ledger,
            &mut event,
            body::DEFAULT_BUILD_STEP_BUDGET,
        ) {
            Poll::Pending => return Ok(Poll::Pending),
            Poll::Ready(Ok(part)) => part,
            Poll::Ready(Err(error)) => {
                let reason =
                    crate::wire::Failure::Route(<R::Codec as body::Codec<'d>>::reject(&error))
                        .body();
                *tag = empty;
                let loan = unsafe { ledger.bind_mut(&mut *body).into_slot() };
                let reason = unsafe { abandon_task(fields, loan, &mut ledger, event, reason) };
                exchange.retire(lifecycle, life::Outcome::Rejected);
                turn.capture = Default::default();
                return Err(reason);
            }
        };
        let fields = unsafe { ptr::read(fields) };
        *tag = empty;
        let loan = unsafe { ledger.bind_mut(&mut *body).into_slot() };
        let request: R::Input =
            body::Body::request::<R, _, _>(loan, part, fields, *id, &mut ledger, &mut event).into();
        drop(event);
        Ok(Poll::Ready(request))
    });
    match outcome {
        Err(reason) => {
            *turn.deferred_action = Some(reason);
            ControlFlow::Break(unsafe {
                turn.idle(state, input, native, lifecycle, exchange.connection())
            })
        }
        Ok(Poll::Pending) => ControlFlow::Break(unsafe {
            turn.idle(state, input, native, lifecycle, exchange.connection())
        }),
        Ok(Poll::Ready(request)) => {
            let id = *id;
            let response = *response;
            unsafe {
                install_task::<
                    false,
                    false,
                    Q,
                    Root,
                    Activity,
                    Switch,
                    ID,
                    W,
                    F,
                    M,
                    L,
                    State,
                    _,
                    (),
                    Timer,
                    Maker,
                    _,
                    A,
                >(
                    state,
                    turn,
                    input,
                    lifecycle,
                    pool,
                    quota,
                    (),
                    exchange,
                    id,
                    response,
                    0,
                    request,
                    maker,
                    application,
                    timer,
                    native,
                )
            }
        }
    }
}

unsafe fn abandon_task<'d, C, P, B, H, O, E>(
    fields: *mut H,
    loan: body::credit::raw::Loan<
        o3::mem::slot::Occupied<
            '_,
            body::Body<'d, C, (), (), P, <C::Buffer as body::Buffer<'d>>::Credit, B>,
        >,
        O,
    >,
    ledger: &mut body::credit::raw::Ledger<'_, O>,
    event: E,
    reason: sark_http::payload::fixed::Body<'d>,
) -> sark_http::payload::fixed::Body<'d>
where
    C: body::Codec<'d>,
    P: body::admit::Phase,
    B: body::admit::Extent,
    O: body::credit::Origin,
    E: body::credit::Evidence,
{
    let release = body::Body::release(loan);
    unsafe {
        core::ptr::drop_in_place(fields);
    }
    match release.try_abandon(ledger, event) {
        Ok(()) => reason,
        Err(error) => crate::wire::Failure::task_credit(error),
    }
}

/// # Safety
/// State owns this Input and Finished destination with the same body address.
pub unsafe fn resume_task_input<
    'pool,
    'brand,
    'store,
    'env,
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    const BUILD: bool,
    const Q: usize,
    const N: usize,
    Tag: Copy,
    B: body::admit::Extent,
    Frame,
    E,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
    R,
    State,
    Timer,
    Maker,
    Future,
    Flat,
    Domain,
    A,
>(
    selected: slot::Occupied<'_, TaskInput<'d, Tag, R, conn::Id<'d, ID>, B, Frame>>,
    progress: Result<Option<crate::wire::body::fixed::Complete>, E>,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    pool: &'pool mut StreamPool<'brand, 'store, 'd, Flat, Domain, N>,
    quota: [&mut u32; Q],
    maker: &Maker,
    application: &'env State,
    timer: &Timer,
    empty: Tag,
    work_tag: Tag,
    finished_tag: Tag,
    native: Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    E: From<body::ingress::Error>,
    crate::wire::Failure: From<E>,
    Root: drive::Request,
    Switch: crate::switch::Engine<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    R: sark_core::route::Own<'d>,
    Activity: drive::Activity
        + drive::Activity<dope::core::executor::task::storage::fixed::Id<'brand, 'd, Domain>>,
    Maker: Copy + FnOnce((R::Input, &'env State, Timer)) -> Future,
    Timer: Copy,
    A: Destination<
            dispatch::Never,
            Future = Future,
            Id = sark_http::request::Id<'d>,
            Key = dope::core::executor::task::storage::fixed::Id<'brand, 'd, Domain>,
            Member = slab::raw::Anchored<
                'pool,
                Flat,
                Domain,
                { u32::MAX },
                false,
                1,
                o3::depot::arena::slab::Heap,
            >,
        > + From<StreamAdmit<'pool, 'brand, 'd, Flat, Domain>>,
{
    use core::{ptr, task::Poll};
    use dope::core::BranchError::{First, Second};
    use sark_core::{
        body::{self, Codec as _},
        life,
    };
    let destination = unsafe {
        ptr::addr_of_mut!((*state.cast::<TaskFinished<'d, Tag, R, conn::Id<'d, ID>>>()).body).cast()
    };
    let mut selected = mem::ManuallyDrop::new(selected.into_uninit());
    let selected = selected.get_mut().as_mut_ptr();
    let exchange = unsafe { (*selected).exchange };
    let account = unsafe { &mut *ptr::addr_of_mut!((*selected).account) };
    let outcome = account.scope(|mut ledger| {
        let tag = unsafe { &mut *ptr::addr_of_mut!((*selected).tag) };
        let fields = unsafe { ptr::addr_of_mut!((*selected).fields) };
        let body = unsafe { &mut *ptr::addr_of_mut!((*selected).body) };
        let ingress = unsafe { &mut *ptr::addr_of_mut!((*selected).ingress) };
        let mut event;
        let error = 'wire: {
            let complete = match progress {
                Ok(complete) => complete,
                Err(error) => {
                    event = lifecycle.body(exchange);
                    break 'wire crate::wire::Failure::from(error);
                }
            };
            if complete.is_none() {
                turn.body_progress = crate::server::deadline::Body::Progress;
                input.consume_max(usize::MAX);
            }
            event = lifecycle.body(exchange);
            let limits =
                body::credit::Limits::new(body.max_body(), body::DEFAULT_MAX_REQUEST_CHUNKS);
            let mut loan = unsafe { ledger.bind_mut(&mut *body) };
            let pushed = match complete {
                Some(_) => {
                    // SAFETY: the parser completed this exact ingress/ranges pair.
                    let outcome = match unsafe {
                        <R::Codec as body::Codec<'d>>::finish_ingress(
                            &mut loan,
                            ingress,
                            turn.ranges,
                            &mut ledger,
                            &mut event,
                            limits,
                            limits,
                        )
                    } {
                        Ok(()) => Ok(()),
                        Err(First(error)) => {
                            break 'wire crate::wire::Failure::from(E::from(error));
                        }
                        Err(Second(error)) => Err(error),
                    };
                    turn.body_progress = crate::server::deadline::Body::Progress;
                    outcome
                }
                None => {
                    body::ingress::Ingress::<'d, <R::Codec as body::Codec<'d>>::Buffer>::push_to(
                        ingress,
                        &mut loan,
                        &mut ledger,
                        &mut event,
                        limits,
                        limits,
                    )
                    .map_err(body::PushError::discard)
                }
            };
            'pushed: {
                let reason = match pushed {
                    Err(body::PushError::Body(error)) => crate::wire::Failure::task_body(error),
                    Err(body::PushError::Codec(rejected)) => {
                        let ((), error) = rejected.into_parts();
                        crate::wire::Failure::Route(<R::Codec>::reject_push(&error)).body()
                    }
                    Ok(()) => {
                        if BUILD {
                            let loan = unsafe { ledger.bind_mut(&mut *body) };
                            match body::Body::step_open(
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
                                    crate::wire::Failure::Route(<R::Codec>::reject(&error)).body()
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
                lifecycle.reject(exchange);
                unsafe {
                    ptr::drop_in_place(ingress);
                }
                turn.ranges.clear();
                return Err(reason);
            }
            drop(event);
            let Some(complete) = complete else {
                return Ok(Poll::Pending);
            };
            lifecycle.observe(life::Event::InputFinished(exchange));
            let mut event = lifecycle.body(exchange);
            *tag = empty;
            unsafe {
                ptr::drop_in_place(ingress);
            }

            let loan = unsafe { ledger.bind_mut(body).into_slot() };
            let mut loan = match unsafe {
                body::Body::close_exact_at(loan, destination, complete.body_len)
            } {
                Ok(loan) => loan,
                Err(rejected) => {
                    let (loan, error) = rejected.into_parts();
                    let reason = crate::wire::Failure::task_body(error);
                    let reason = unsafe { abandon_task(fields, loan, &mut ledger, event, reason) };
                    exchange.retire(lifecycle, life::Outcome::Rejected);
                    turn.capture = Default::default();
                    return Err(reason);
                }
            };
            let part = match <R::Codec>::finish_part(
                loan.reborrow(),
                &mut ledger,
                &mut event,
                body::DEFAULT_BUILD_STEP_BUDGET,
            ) {
                Poll::Pending => {
                    drop(loan.into_uninit());
                    unsafe {
                        ptr::addr_of_mut!(
                            (*state.cast::<TaskFinished<'d, Tag, R, conn::Id<'d, ID>>>()).frame
                        )
                        .write(());
                    }
                    *tag = finished_tag;
                    drop(event);
                    input.consume_max(complete.consumed);
                    turn.ranges.clear();
                    turn.capture = Default::default();
                    return Ok(Poll::Pending);
                }
                Poll::Ready(Ok(part)) => part,
                Poll::Ready(Err(error)) => {
                    let reason = crate::wire::Failure::Route(<R::Codec>::reject(&error)).body();
                    let reason = unsafe { abandon_task(fields, loan, &mut ledger, event, reason) };
                    exchange.retire(lifecycle, life::Outcome::Rejected);
                    turn.capture = Default::default();
                    return Err(reason);
                }
            };
            let fields = unsafe { ptr::read(fields) };
            let id = unsafe { (*selected).id };
            let request: R::Input =
                body::Body::request::<R, _, _>(loan, part, fields, id, &mut ledger, &mut event)
                    .into();
            drop(event);
            return Ok(Poll::Ready((complete.consumed, request)));
        };
        *tag = empty;
        let loan = unsafe { ledger.bind_mut(body).into_slot() };
        let release = body::Body::release(loan);
        unsafe {
            ptr::drop_in_place(fields);
        }
        release.discard(event);
        exchange.retire(lifecycle, life::Outcome::Cancelled);
        unsafe {
            ptr::drop_in_place(ingress);
        }
        turn.ranges.clear();
        lifecycle.diagnostic(&error);
        Err(error.body())
    });
    match outcome {
        Err(reason) => {
            *turn.deferred_action = Some(reason);
            ControlFlow::Break(unsafe {
                turn.idle(state, input, native, lifecycle, exchange.connection())
            })
        }
        Ok(Poll::Pending) => ControlFlow::Break(unsafe {
            turn.idle(state, input, native, lifecycle, exchange.connection())
        }),
        Ok(Poll::Ready((consumed, request))) => {
            let (id, response) = unsafe { ((*selected).id, (*selected).response) };
            unsafe {
                install_task::<
                    false,
                    true,
                    Q,
                    Root,
                    Activity,
                    Switch,
                    ID,
                    W,
                    F,
                    M,
                    L,
                    State,
                    _,
                    (),
                    Timer,
                    Maker,
                    _,
                    A,
                >(
                    state,
                    turn,
                    input,
                    lifecycle,
                    pool,
                    quota,
                    (),
                    exchange,
                    id,
                    response,
                    consumed,
                    request,
                    maker,
                    application,
                    timer,
                    native,
                )
            }
        }
    }
}

type DiscardedTaskInput<'d, Tag, R, K, B, Frame> = Input<
    Tag,
    <R as sark_core::route::Own<'d>>::Fields,
    crate::wire::response::Context,
    sark_core::life::exchange::Id<K, u64>,
    sark_http::request::Id<'d>,
    (),
    body::Body<'d, (), (), (), body::admit::Open, (), B>,
    (),
    Frame,
>;

type DiscardedTaskFinished<'d, Tag, R, K> = Input<
    Tag,
    <R as sark_core::route::Own<'d>>::Fields,
    crate::wire::response::Context,
    sark_core::life::exchange::Id<K, u64>,
    sark_http::request::Id<'d>,
    (),
    body::Body<'d, (), (), (), body::admit::Finished>,
    (),
    (),
>;

/// # Safety
/// State owns this Input and Finished destination with the same body address.
pub unsafe fn resume_discarded_input<
    'pool,
    'brand,
    'store,
    'env,
    'out,
    'a,
    'w,
    'd: 'a + 'w,
    const Q: usize,
    const N: usize,
    Tag: Copy,
    B: body::admit::Extent,
    Frame,
    E,
    Root,
    Activity,
    Switch,
    ID,
    W,
    F,
    M,
    L,
    R,
    State,
    Timer,
    Maker,
    Future,
    Flat,
    Domain,
    A,
>(
    selected: slot::Occupied<'_, DiscardedTaskInput<'d, Tag, R, conn::Id<'d, ID>, B, Frame>>,
    progress: Result<Option<crate::wire::body::fixed::Complete>, E>,
    input: &mut crate::Cursor<'_, '_>,
    state: *mut Root,
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    lifecycle: &mut L,
    pool: &'pool mut StreamPool<'brand, 'store, 'd, Flat, Domain, N>,
    quota: [&mut u32; Q],
    maker: &Maker,
    application: &'env State,
    timer: &Timer,
    empty: Tag,
    native: Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
) -> ControlFlow<
    drive::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, sark_core::manifold::Content<'d, F>, L::TransportTag, M>,
>
where
    crate::wire::Failure: From<E>,
    Root: drive::Request,
    Switch: crate::switch::Engine<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    R: sark_core::route::Own<'d, Codec = ()>,
    Activity: drive::Activity
        + drive::Activity<dope::core::executor::task::storage::fixed::Id<'brand, 'd, Domain>>,
    Maker: Copy + FnOnce((R::Input, &'env State, Timer)) -> Future,
    Timer: Copy,
    A: Destination<
            dispatch::Never,
            Future = Future,
            Id = sark_http::request::Id<'d>,
            Key = dope::core::executor::task::storage::fixed::Id<'brand, 'd, Domain>,
            Member = slab::raw::Anchored<
                'pool,
                Flat,
                Domain,
                { u32::MAX },
                false,
                1,
                o3::depot::arena::slab::Heap,
            >,
        > + From<StreamAdmit<'pool, 'brand, 'd, Flat, Domain>>,
{
    use core::ptr;
    use sark_core::{
        body::{
            self,
            credit::{Disposition, Evidence as _},
        },
        life,
    };
    let destination = unsafe {
        ptr::addr_of_mut!(
            (*state.cast::<DiscardedTaskFinished<'d, Tag, R, conn::Id<'d, ID>>>()).body
        )
        .cast()
    };
    let mut selected = mem::ManuallyDrop::new(selected.into_uninit());
    let selected = selected.get_mut().as_mut_ptr();
    let Input {
        tag,
        fields,
        body,
        ingress,
        exchange,
        ..
    } = unsafe { &mut *selected };
    let exchange = *exchange;
    let complete = match progress {
        Err(error) => {
            let error = crate::wire::Failure::from(error);
            let mut event = lifecycle.body(exchange);
            *tag = empty;
            let owner: o3::mem::slot::Occupied<
                '_,
                body::Body<'d, (), (), (), body::admit::Open, (), B>,
            > = unsafe {
                o3::mem::slot::raw::Vacant::new(&mut *ptr::from_mut(body).cast()).assume_init()
            };
            drop(owner);
            unsafe {
                ptr::drop_in_place(fields);
            }
            event.released(Default::default(), Disposition::Discarded);
            drop(event);
            exchange.retire(lifecycle, life::Outcome::Cancelled);
            unsafe {
                ptr::drop_in_place(ingress);
            }
            turn.ranges.clear();
            lifecycle.diagnostic(&error);
            *turn.deferred_action = Some(error.body());
            return ControlFlow::Break(unsafe {
                turn.idle(state, input, native, lifecycle, exchange.connection())
            });
        }
        Ok(complete) => complete,
    };
    turn.body_progress = crate::server::deadline::Body::Progress;
    if complete.is_none() {
        input.consume_max(usize::MAX);
    }
    drop(lifecycle.body(exchange));
    let Some(complete) = complete else {
        return ControlFlow::Break(unsafe {
            turn.idle(state, input, native, lifecycle, exchange.connection())
        });
    };
    lifecycle.observe(life::Event::InputFinished(exchange));
    let mut event = lifecycle.body(exchange);
    *tag = empty;
    unsafe {
        ptr::drop_in_place(ingress);
    }

    let owner: o3::mem::slot::Occupied<'_, body::Body<'d, (), (), (), body::admit::Open, (), B>> =
        unsafe { o3::mem::slot::raw::Vacant::new(&mut *ptr::from_mut(body).cast()).assume_init() };
    let owner =
        match unsafe { body::Body::close_buffered_exact_at(owner, destination, complete.body_len) }
        {
            Ok(owner) => owner,
            Err(rejected) => {
                let (owner, error) = rejected.into_parts();
                let reason = crate::wire::Failure::task_body(error);
                drop(owner);
                unsafe {
                    ptr::drop_in_place(fields);
                }
                event.released(Default::default(), Disposition::Discarded);
                drop(event);
                exchange.retire(lifecycle, life::Outcome::Rejected);
                turn.capture = Default::default();
                *turn.deferred_action = Some(reason);
                return ControlFlow::Break(unsafe {
                    turn.idle(state, input, native, lifecycle, exchange.connection())
                });
            }
        };
    let fields = unsafe { ptr::read(fields) };
    let (id, response) = unsafe { ((*selected).id, (*selected).response) };
    let value = body::Body::finish_buffered(owner, ());
    let request = R::finish(fields, value, complete.body_len, id).into();
    event.build_ready();
    event.released(Default::default(), Disposition::Admitted);
    drop(event);
    unsafe {
        install_task::<
            false,
            true,
            Q,
            Root,
            Activity,
            Switch,
            ID,
            W,
            F,
            M,
            L,
            State,
            _,
            (),
            Timer,
            Maker,
            _,
            A,
        >(
            state,
            turn,
            input,
            lifecycle,
            pool,
            quota,
            (),
            exchange,
            id,
            response,
            complete.consumed,
            request,
            maker,
            application,
            timer,
            native,
        )
    }
}

type DuplexRequest<'env, R, State> = <R as sark_core::duplex::Route<'env, State>>::Request;
type DuplexCodec<'env, R, State> =
    <DuplexRequest<'env, R, State> as sark_core::route::Schema>::Body;
type DuplexHead<'env, R, State> = <DuplexRequest<'env, R, State> as sark_core::route::Schema>::Head;
type DuplexProjection<'env, R, State, O> =
    <DuplexHead<'env, R, State> as sark_core::request::raw::Projection<
        DuplexRequest<'env, R, State>,
    >>::Data<O>;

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
    turn: &mut drive::Turn<'_, 'd, Activity, L::Session, Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    lifecycle: &mut L,
    id: conn::Id<'d, ID>,
    exchange: sark_core::life::exchange::Id<conn::Id<'d, ID>, u64>,
    response: crate::wire::response::Context,
    consumed: usize,
    source: S,
    raw: Switch::Raw,
    mut native: Empty<
        'out,
        'a,
        'w,
        'd,
        ID,
        W,
        sark_core::manifold::Content<'d, F>,
        L::TransportTag,
        M,
    >,
) -> drive::Completion
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    F: data::raw::Payload<'d>,
    M: exec::Mode,
    Root: drive::Request,
    Activity: drive::Activity,
    Switch: crate::switch::Engine<'d>,
    L: sark_core::life::sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    use sark_core::life;
    use sark_http::{h1::switch::Kind, payload::fixed};
    drop(source);
    if HEAD {
        lifecycle.observe(life::Event::InputFinished(exchange));
    }
    lifecycle.commit(turn.session, exchange, 0, Default::default());
    exchange.retire(lifecycle, life::Outcome::Completed);
    if let Err(error) = input.advance(consumed) {
        turn.ranges.clear();
        let error = crate::wire::Failure::Input(error);
        lifecycle.diagnostic(&error);
        *turn.deferred_action = Some(error.body());
        drop(raw);
        native.get_mut().truncate(turn.checkpoint);
        turn.capture = Default::default();
        return unsafe { turn.idle(state, input, native, lifecycle, id) };
    }
    turn.ranges.clear();
    let kind = if UPGRADE {
        Kind::Upgrade
    } else {
        Kind::Connect
    };
    let staged = match turn
        .transitions
        .try_stage(crate::switch::Transition::new(kind, raw))
    {
        Ok(staged) => staged,
        Err(error) => {
            let reason = crate::pump::Reject::Switch {
                actual: error.mode(),
                attempted: error.attempted(),
            };
            drop(error);
            native.get_mut().truncate(turn.checkpoint);
            turn.capture = Default::default();
            return turn.switched(input, native, Err(reason));
        }
    };
    turn.capture = Default::default();
    if !UPGRADE {
        let body = fixed::Body::new(response.version().connect());
        if o3::buffer::write::Sink::write_slice(&mut native.get_mut().header(), body.as_slice())
            .is_err()
        {
            let native = Output::stage(native, body);
            turn.settle(input, Some(staged))?;
            return Ok(
                drive::publish(native, lifecycle, turn.session, id, turn.connection)
                    .map(|()| super::Flow::Continue),
            );
        }
    }
    turn.switched(input, native, Ok(staged))
}

fn open_duplex_value<'value, 'env, 'd: 'env, R, State, O, V>(
    projected: &DuplexProjection<'env, R, State, O>,
    value: &'value mut V,
    application: &'env State,
) -> Result<R::Session, crate::wire::Failure>
where
    R: sark_core::duplex::Route<'env, State>,
    R::Session: sark_core::duplex::Session<'d>,
    O: sark_http::request::Source,
    DuplexRequest<'env, R, State>: sark_core::route::Project<'d, &'value mut V>,
{
    let result = {
        match <DuplexRequest<'env, R, State> as sark_core::route::Project<'d, &'value mut V>>::try_view::<O>(
            projected, value,
        ) {
            Ok(input) => Ok(R::open::<O, &'value mut V, ()>(input, application)),
            Err(error) => Err(crate::wire::Failure::Route(
                <DuplexRequest<'env, R, State> as sark_core::route::Project<'d, &'value mut V>>::reject(error))),
        }
    };
    result
}

fn task_ready<C: Copy, L: sequence::Mode<C>, const FRESH: bool, const SLOTS: usize>(
    lifecycle: &mut L,
    exchange: exchange::Id<C, u64>,
) {
    if FRESH {
        lifecycle.observe(life::Event::TaskPollReady(exchange));
    }
    if !FRESH || SLOTS != 0 {
        if let Some(observer) = lifecycle.observer() {
            life::Observer::audit(
                observer,
                exchange.connection(),
                life::audit::Snapshot::default().task_slots(SLOTS),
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
    native: drive::Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    capture: &mut L::Response,
    connection: Connection,
    members: [slab::raw::Anchored<'_, Flat, Domain>; N],
    active: &mut Activity,
    quota: [&mut u32; Q],
    length: [&fixed::Body<'d>; LENGTH],
) where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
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
            Output::finish(native, connection.into());
            task_ready::<_, _, FRESH, 0>(lifecycle, exchange);
        }
        Some(record) => {
            let copied = drive::copied(lifecycle, exchange, mem::take(record));
            let len = if LENGTH == 0 { copied } else { length[0].len() };
            let empty = hold::Charge::default();
            unsafe {
                task_release(members, active, quota);
            }
            Output::finish(native, connection.into());
            task_ready::<_, _, FRESH, 0>(lifecycle, exchange);
            lifecycle.commit_link(session, exchange, len, empty, empty);
            lifecycle.accept(session, exchange, empty);
        }
    }
    exchange.retire(lifecycle, life::Outcome::Completed);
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
    native: drive::Full<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    capture: &mut L::Response,
    connection: Connection,
    members: [slab::raw::Anchored<'_, Flat, Domain>; N],
    active: &mut Activity,
    quota: [&mut u32; Q],
) -> Result<(), write::body::Failure>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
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
            Output::try_publish(native, tag, connection.into())?;
            task_ready::<_, _, FRESH, 0>(lifecycle, exchange);
        }
        Some(record) => {
            let fact = mem::take(record);
            drive::copied(lifecycle, exchange, fact);
            let (native, charge) = Output::measure_observed(native);
            let len = native.charge().bytes().get();
            let linked = match fact {
                Record::Linked => charge,
                Record::Copied(_) | Record::None => hold::Charge::default(),
            };
            let tag = if charge.resident_bytes != 0 {
                lifecycle.tag(exchange, charge)
            } else {
                L::TransportTag::default()
            };
            unsafe {
                task_release(members, active, quota);
            }
            Output::try_publish(native, tag, connection.into())?;
            task_ready::<_, _, FRESH, 0>(lifecycle, exchange);
            lifecycle.commit_link(session, exchange, len, charge, linked);
            lifecycle.accept(session, exchange, charge);
        }
    }
    exchange.retire(lifecycle, life::Outcome::Completed);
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
        drive::Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
        drive::Full<'out, 'a, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
        Key,
    >,
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    capture: &mut L::Response,
    connection: &mut Connection,
    checkpoint: usize,
    members: [slab::raw::Anchored<'_, Flat, Domain>; N],
    active: &mut Activity,
    quota: [&mut u32; Q],
) -> Result<(), write::body::Failure>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Activity: Default,
{
    match result {
        Written::Inline(native) => unsafe {
            task_inline::<_, _, _, _, _, _, _, _, FRESH, N, Q, 0>(
                native,
                lifecycle,
                session,
                exchange,
                capture,
                *connection,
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
                        lifecycle,
                        session,
                        exchange,
                        capture,
                        *connection,
                        members,
                        active,
                        quota,
                        [&body],
                    );
                }
            } else {
                let native = Output::stage(native, body);
                unsafe {
                    task_external::<_, _, _, _, _, _, _, _, FRESH, N, Q>(
                        native,
                        lifecycle,
                        session,
                        exchange,
                        capture,
                        *connection,
                        members,
                        active,
                        quota,
                    )?;
                }
            }
        }
        Written::External(native) => unsafe {
            task_external::<_, _, _, _, _, _, _, _, FRESH, N, Q>(
                native,
                lifecycle,
                session,
                exchange,
                capture,
                *connection,
                members,
                active,
                quota,
            )?;
        },
        Written::Stream(native, key) => {
            drop(key);
            Output::finish_and_wake(native, (*connection).into());
            task_ready::<_, _, FRESH, 1>(lifecycle, exchange);
            let empty = hold::Charge::default();
            lifecycle.commit(session, exchange, 0, empty);
            lifecycle.accept(session, exchange, empty);
        }
        Written::Rejected(mut native, error) => {
            native.get_mut().truncate(checkpoint);
            if !matches!(error, crate::wire::Failure::Route(_)) {
                lifecycle.diagnostic(&error);
            }
            *connection = Connection::Close;
            let body = error.body();
            unsafe {
                task_release(members, active, quota);
            }
            if body.is_empty() {
                Output::finish(native, (*connection).into());
            } else {
                let native = Output::stage(native, body);
                Output::try_publish(native, L::TransportTag::default(), (*connection).into())?;
            }
            task_ready::<_, _, FRESH, 0>(lifecycle, exchange);
            exchange.retire(lifecycle, life::Outcome::Rejected);
        }
    }
    Ok(())
}

/// # Safety
/// child, id and response are the exact disjoint projections of member.
/// FRESH names Future; otherwise child points to its completed value.
/// destination only installs this member's typed variants after their old value ends.
pub unsafe fn poll_task<
    'slot,
    'w,
    'd: 'w,
    const ACTIVATE: bool,
    const FRESH: bool,
    const STREAM: bool,
    const Q: usize,
    F,
    Reply,
    E,
    R,
    Flat,
    Domain,
    ID,
    W,
    B,
    M,
    L,
    Activity,
    A,
>(
    member: slab::raw::Anchored<'slot, Flat, Domain>,
    child: NonNull<()>,
    id: *const sark_http::request::Id<'d>,
    response: *const crate::wire::response::Context,
    destination: A,
    active: &mut Activity,
    quota: [&mut u32; Q],
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    connection: &mut Connection,
    deferred_action: &Option<fixed::Body<'d>>,
    clock: &crate::server::date::Clock,
    ctx: &mut conn::Ctx<'_, 'w, 'd, ID, W, Content<'d, B>, L::TransportTag, M>,
    driver: &mut driver::Local<'d>,
    poll_future: bool,
) -> ControlFlow<()>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    M: exec::Mode,
    for<'mode> reserve::Capacity<HEADER_CAPACITY>: TryFrom<&'mode M::Reserve<HEADER_CAPACITY>>,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Activity: Default,
    R: crate::route::PolicyOf,
    F: task::Fiber<'d, Output = Result<Reply, E>>,
    Reply: dispatch::Response<'d, 'd, R>,
    E: Into<sark_core::route::Reject>,
    A: Destination<
            Reply::Stream,
            Capture = dispatch::Sync,
            Completed = Result<Reply, E>,
            Id = sark_http::request::Id<'d>,
        >,
{
    const {
        assert!(Q <= 1);
    }
    if !ACTIVATE && deferred_action.is_some() {
        return ControlFlow::Continue(());
    }
    let mut output_slot;
    let completed;
    let native = 'admitted: {
        if !FRESH {
            if !poll_future && ctx.pending_output() == egress::Pending::Present {
                return ControlFlow::Break(());
            }
            output_slot = MaybeUninit::uninit();
            let cause = {
                let admitted = ctx.try_output(driver, &mut output_slot);
                match admitted {
                    Ok(native) => {
                        completed = unsafe { ptr::read(child.cast::<Result<Reply, E>>().as_ptr()) };
                        break 'admitted native;
                    }
                    Err(cause) => cause,
                }
            };
            match cause {
                write::error::Admission::Deferred(_) => {
                    task_ready::<_, _, false, 1>(lifecycle, exchange);
                    return ControlFlow::Break(());
                }
                write::error::Admission::Closed => {
                    member.discard();
                    *active = Activity::default();
                    for credit in quota {
                        *credit += 1;
                    }
                    if matches!(*connection, Connection::Close) {
                        ctx.close_after();
                    }
                }
                write::error::Admission::Rejected(cause) => {
                    member.discard();
                    *active = Activity::default();
                    for credit in quota {
                        *credit += 1;
                    }
                    ctx.reject_write(write::body::Failure::Capacity(cause));
                }
            }
            task_ready::<_, _, false, 0>(lifecycle, exchange);
            exchange.retire(lifecycle, life::Outcome::Rejected);
            return ControlFlow::Break(());
        }
        if !poll_future {
            return ControlFlow::Break(());
        }
        if L::ENABLED && ctx.work().remaining() == 0 {
            ctx.wake_target().wake();
            return ControlFlow::Break(());
        }
        let selected = child.cast::<F>().as_ptr();
        let polled = {
            let mut cx = task::Context::new(ctx.wake_target(), ctx.work(), driver);
            let child = unsafe { Pin::new_unchecked(&mut *selected) };
            unsafe { dope::core::executor::task::context::raw::poll_budgeted(child, &mut cx) }
        };
        let Poll::Ready(value) = polled else {
            lifecycle.observe(life::Event::TaskPollPending(exchange));
            return ControlFlow::Break(());
        };
        unsafe {
            ptr::drop_in_place(selected);
        }
        output_slot = MaybeUninit::uninit();
        let cause = {
            let admitted = ctx.try_output(driver, &mut output_slot);
            match admitted {
                Ok(native) => {
                    completed = value;
                    break 'admitted native;
                }
                Err(cause) => cause,
            }
        };
        match cause {
            write::error::Admission::Deferred(_) => {
                unsafe {
                    destination.defer(value, *id, *response);
                }
                task_ready::<_, _, true, 1>(lifecycle, exchange);
                return ControlFlow::Break(());
            }
            write::error::Admission::Closed => {
                drop(value);
                unsafe {
                    task_release([member], active, quota);
                }
                if matches!(*connection, Connection::Close) {
                    ctx.close_after();
                }
            }
            write::error::Admission::Rejected(cause) => {
                drop(value);
                unsafe {
                    task_release([member], active, quota);
                }
                ctx.reject_write(write::body::Failure::Capacity(cause));
            }
        }
        task_ready::<_, _, true, 0>(lifecycle, exchange);
        exchange.retire(lifecycle, life::Outcome::Rejected);
        return ControlFlow::Break(());
    };
    let (id, response) = unsafe { (*id, *response) };
    let checkpoint = native.len();
    let date = match R::POLICY.date {
        sark_http::h1::head::response::Date::Include => Some(clock.load()),
        sark_http::h1::head::response::Date::Omit => None,
    };
    let response = response.with_connection(*connection);
    let mut capture = L::Response::default();
    let result = match completed {
        Err(error) => Written::Rejected(native, crate::wire::Failure::Route(error.into())),
        Ok(completed) => <Reply as dispatch::Response<'d, 'd, R>>::consume(
            completed,
            Encoder {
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
                stream: destination,
            },
        ),
    };
    let result = if STREAM {
        unsafe {
            task_complete::<_, _, _, _, _, _, _, _, _, FRESH, 1, Q>(
                result,
                lifecycle,
                session,
                exchange,
                &mut capture,
                connection,
                checkpoint,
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
            task_complete::<ID, W, B, M, L, Flat, Domain, Activity, (A::Key, A::Member), FRESH, 0, 0>(
                result,
                lifecycle,
                session,
                exchange,
                &mut capture,
                connection,
                checkpoint,
                [],
                active,
                [],
            )
        }
    };
    if let Err(cause) = result {
        ctx.reject_write(cause);
        task_ready::<_, _, FRESH, 0>(lifecycle, exchange);
        exchange.retire(lifecycle, life::Outcome::Rejected);
    }
    ControlFlow::Break(())
}

fn stream_ready<C: Copy, L: sequence::Mode<C>, const FRESH: bool, const CHUNK: bool>(
    lifecycle: &mut L,
    exchange: exchange::Id<C, u64>,
) {
    if FRESH && CHUNK {
        lifecycle.observe(life::Event::TaskCancelled(exchange));
    } else {
        task_ready::<_, _, FRESH, 0>(lifecycle, exchange);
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
    lifecycle: &mut L,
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
    stream_ready::<_, _, FRESH, CHUNK>(lifecycle, exchange);
    exchange.retire(lifecycle, outcome);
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
    error: o3::mem::Rejected<crate::server::payload::Frame<'d>, write::body::Failure>,
    tag: L::TransportTag,
    member: slab::raw::Anchored<'_, Flat, Domain>,
    active_tag: &mut u8,
    quota: [&mut u32; Q],
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    connection: &mut Connection,
    ctx: &mut conn::Ctx<
        '_,
        'w,
        'd,
        ID,
        W,
        Content<'d, crate::server::payload::Frame<'d>>,
        L::TransportTag,
        M,
    >,
) -> ControlFlow<()>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    let (value, cause) = error.into_parts();
    ctx.reject_write(cause);
    *connection = Connection::Close;
    ctx.close_after();
    drop(value);
    if let Some((owner, charge)) = lifecycle.transport(ctx.id(), tag) {
        lifecycle.unstage(session, owner, charge);
    }
    member.discard();
    *active_tag = 0;
    for credit in quota {
        *credit += 1;
    }
    stream_ready::<_, _, FRESH, CHUNK>(lifecycle, exchange);
    exchange.retire(lifecycle, life::Outcome::Rejected);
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
    error: o3::mem::Rejected<
        slot::Occupied<
            'value,
            (
                egress::NonEmpty<crate::server::payload::Frame<'d>, M::Bound>,
                L::TransportTag,
            ),
        >,
        write::body::Error,
    >,
    member: slab::raw::Anchored<'_, Flat, Domain>,
    active_tag: &mut u8,
    quota: [&mut u32; Q],
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    connection: &mut Connection,
    ctx: &mut conn::Ctx<
        '_,
        'w,
        'd,
        ID,
        W,
        Content<'d, crate::server::payload::Frame<'d>>,
        L::TransportTag,
        M,
    >,
) -> ControlFlow<()>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    let (value, cause) = error.into_parts();
    match cause {
        write::body::Error::Deferred(_) => {
            mem::forget(value.into_uninit());
            *active_tag = 2;
            if !CHUNK {
                task_ready::<_, _, FRESH, 1>(lifecycle, exchange);
            }
            return ControlFlow::Break(());
        }
        write::body::Error::Closed => {}
        write::body::Error::Rejected(cause) => {
            ctx.reject_write(write::body::Failure::Capacity(cause))
        }
        write::body::Error::Unavailable(cause) => {
            ctx.reject_write(write::body::Failure::Reserve(cause))
        }
    }
    *connection = Connection::Close;
    ctx.close_after();
    let tag = value.1;
    drop(value);
    if let Some((owner, charge)) = lifecycle.transport(ctx.id(), tag) {
        lifecycle.unstage(session, owner, charge);
    }
    member.discard();
    *active_tag = 0;
    for credit in quota {
        *credit += 1;
    }
    stream_ready::<_, _, FRESH, CHUNK>(lifecycle, exchange);
    exchange.retire(lifecycle, life::Outcome::Rejected);
    ControlFlow::Continue(())
}

unsafe fn stream_end<
    'w,
    'd: 'w,
    Flat,
    Domain,
    Key,
    ID,
    W,
    M,
    L,
    const FRESH: bool,
    const Q: usize,
>(
    member: slab::raw::Anchored<'_, Flat, Domain>,
    active: &mut drive::Active<
        Key,
        (
            egress::NonEmpty<crate::server::payload::Frame<'d>, M::Bound>,
            L::TransportTag,
        ),
    >,
    quota: [&mut u32; Q],
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    connection: &mut Connection,
    ctx: &mut conn::Ctx<
        '_,
        'w,
        'd,
        ID,
        W,
        Content<'d, crate::server::payload::Frame<'d>>,
        L::TransportTag,
        M,
    >,
    driver: &mut driver::Local<'d>,
) -> ControlFlow<()>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    let (active_tag, pending) = unsafe { self::pending(active) };
    let value = if *active_tag == 2 {
        *active_tag = 1;
        unsafe { slot::raw::Vacant::new(pending).assume_init() }
    } else {
        let value = crate::server::payload::Frame::terminator();
        let charge = value.retention();
        let tag = lifecycle.tag(exchange, charge);
        lifecycle.stage(session, exchange, charge);
        let value = match write::body::prepare::<_, M::Bound>(value) {
            Ok(value) => value,
            Err(error) => {
                return frame_rejected::<_, _, _, _, _, _, FRESH, false, Q>(
                    error, tag, member, active_tag, quota, lifecycle, session, exchange,
                    connection, ctx,
                );
            }
        };
        slot::raw::Vacant::new(pending).insert((value, tag))
    };
    let charge = value.0.as_inner().retention();
    if let Err(error) = ctx.admit(value, driver) {
        return frame_deferred::<_, _, _, _, _, _, FRESH, false, Q>(
            error, member, active_tag, quota, lifecycle, session, exchange, connection, ctx,
        );
    }
    lifecycle.accept(session, exchange, charge);
    member.discard();
    *active_tag = 0;
    for credit in quota {
        *credit += 1;
    }
    if matches!(*connection, Connection::Close) {
        ctx.close_after();
    }
    task_ready::<_, _, FRESH, 0>(lifecycle, exchange);
    exchange.retire(lifecycle, life::Outcome::Completed);
    ControlFlow::Continue(())
}

/// # Safety
/// child is this member's exact pinned stream projection; Active is its Task or Pending.
/// destination installs only its typed End after the stream has been dropped.
pub unsafe fn poll_stream<
    'w,
    'd: 'w,
    const ACTIVATE: bool,
    const FRESH: bool,
    const Q: usize,
    S,
    Item,
    Flat,
    Domain,
    Key,
    ID,
    W,
    M,
    L,
    A,
>(
    member: slab::raw::Anchored<'_, Flat, Domain>,
    child: NonNull<S>,
    destination: A,
    active: &mut drive::Active<
        Key,
        (
            egress::NonEmpty<crate::server::payload::Frame<'d>, M::Bound>,
            L::TransportTag,
        ),
    >,
    quota: [&mut u32; Q],
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    connection: &mut Connection,
    ctx: &mut conn::Ctx<
        '_,
        'w,
        'd,
        ID,
        W,
        Content<'d, crate::server::payload::Frame<'d>>,
        L::TransportTag,
        M,
    >,
    driver: &mut driver::Local<'d>,
) -> ControlFlow<()>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    S: task::Stream<'d, Item = Item>,
    A: Destination<S, End = ()>,
    Item:
        TryInto<sark_http::payload::response::dispatch::chunk::Chunk<'d>, Error: core::fmt::Debug>,
{
    const {
        assert!(Q <= 1);
    }
    if ACTIVATE && ctx.pending_output() == egress::Pending::Present {
        return ControlFlow::Break(());
    }
    if matches!(active, drive::Active::Pending { .. }) {
        let (active_tag, pending) = unsafe { self::pending(active) };
        *active_tag = 1;
        let value = unsafe { slot::raw::Vacant::new(pending).assume_init() };
        let charge = value.0.as_inner().retention();
        if let Err(error) = ctx.admit(value, driver) {
            return frame_deferred::<_, _, _, _, _, _, FRESH, true, Q>(
                error, member, active_tag, quota, lifecycle, session, exchange, connection, ctx,
            );
        }
        lifecycle.accept(session, exchange, charge);
    }
    loop {
        if L::ENABLED && ctx.work().remaining() == 0 {
            ctx.wake_target().wake();
            return ControlFlow::Break(());
        }
        let polled = {
            let mut cx = task::Context::new(ctx.wake_target(), ctx.work(), driver);
            match cx.try_continue() {
                task::Continue::Exhausted => Poll::Pending,
                task::Continue::Permit(permit) => {
                    let admit = cx.admitted(permit);
                    let pinned = unsafe { Pin::new_unchecked(&mut *child.as_ptr()) };
                    let polled = unsafe {
                        dope::core::executor::task::context::raw::poll_next(pinned, admit)
                    };
                    match polled {
                        Poll::Pending => Poll::Pending,
                        Poll::Ready(Some(item)) => Poll::Ready(Some(item.try_into())),
                        Poll::Ready(None) => {
                            unsafe {
                                ptr::drop_in_place(child.as_ptr());
                                destination.end(());
                            }
                            Poll::Ready(None)
                        }
                    }
                }
            }
        };
        match polled {
            Poll::Pending => {
                lifecycle.observe(life::Event::TaskPollPending(exchange));
                return ControlFlow::Break(());
            }
            Poll::Ready(None) => {
                return unsafe {
                    stream_end::<_, _, _, _, _, _, _, FRESH, Q>(
                        member, active, quota, lifecycle, session, exchange, connection, ctx,
                        driver,
                    )
                };
            }
            Poll::Ready(Some(Err(error))) => {
                lifecycle.diagnostic(&error);
                *connection = Connection::Close;
                ctx.close_after();
                return stream_retire::<_, _, _, _, _, FRESH, false, Q>(
                    member,
                    active,
                    quota,
                    lifecycle,
                    exchange,
                    life::Outcome::Rejected,
                );
            }
            Poll::Ready(Some(Ok(item))) => {
                let value = crate::server::payload::Frame::chunk(item);
                let charge = value.retention();
                let tag = lifecycle.tag(exchange, charge);
                lifecycle.stage(session, exchange, charge);
                let (active_tag, pending) = unsafe { self::pending(active) };
                let value = match write::body::prepare::<_, M::Bound>(value) {
                    Ok(value) => value,
                    Err(error) => {
                        return frame_rejected::<_, _, _, _, _, _, FRESH, true, Q>(
                            error, tag, member, active_tag, quota, lifecycle, session, exchange,
                            connection, ctx,
                        );
                    }
                };
                let value = slot::raw::Vacant::new(pending).insert((value, tag));
                let charge = value.0.as_inner().retention();
                if let Err(error) = ctx.admit(value, driver) {
                    return frame_deferred::<_, _, _, _, _, _, FRESH, true, Q>(
                        error, member, active_tag, quota, lifecycle, session, exchange, connection,
                        ctx,
                    );
                }
                lifecycle.accept(session, exchange, charge);
            }
        }
    }
}

/// # Safety
/// The member is its exact End variant and Active is the same Task or Pending.
pub unsafe fn poll_stream_end<
    'w,
    'd: 'w,
    const ACTIVATE: bool,
    const Q: usize,
    Flat,
    Domain,
    Key,
    ID,
    W,
    M,
    L,
>(
    member: slab::raw::Anchored<'_, Flat, Domain>,
    active: &mut drive::Active<
        Key,
        (
            egress::NonEmpty<crate::server::payload::Frame<'d>, M::Bound>,
            L::TransportTag,
        ),
    >,
    quota: [&mut u32; Q],
    lifecycle: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    connection: &mut Connection,
    ctx: &mut conn::Ctx<
        '_,
        'w,
        'd,
        ID,
        W,
        Content<'d, crate::server::payload::Frame<'d>>,
        L::TransportTag,
        M,
    >,
    driver: &mut driver::Local<'d>,
) -> ControlFlow<()>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    const {
        assert!(Q <= 1);
    }
    if ACTIVATE && ctx.pending_output() == egress::Pending::Present {
        return ControlFlow::Break(());
    }
    unsafe {
        stream_end::<_, _, _, _, _, _, _, false, Q>(
            member, active, quota, lifecycle, session, exchange, connection, ctx, driver,
        )
    }
}

pub fn cancel_pending<'d, Key, B: o3::buffer::resident::bound::Bound, ID: Identity, L>(
    active: &mut drive::Active<
        Key,
        (
            egress::NonEmpty<crate::server::payload::Frame<'d>, B>,
            L::TransportTag,
        ),
    >,
    lifecycle: &mut L,
    session: &mut L::Session,
    id: conn::Id<'d, ID>,
) where
    L: sequence::Mode<conn::Id<'d, ID>>,
{
    if matches!(active, drive::Active::Pending { .. }) {
        let (active_tag, pending) = unsafe { self::pending(active) };
        *active_tag = 1;
        let value = unsafe { slot::raw::Vacant::new(pending).assume_init() };
        let tag = value.1;
        drop(value);
        if let Some((owner, charge)) = lifecycle.transport(id, tag) {
            lifecycle.unstage(session, owner, charge);
        }
    }
}

pub fn cancel_task<
    C: Copy,
    L: sequence::Mode<C>,
    Flat,
    Domain,
    Activity: Default,
    const STAGED: bool,
    const Q: usize,
>(
    member: slab::raw::Anchored<'_, Flat, Domain>,
    active: &mut Activity,
    quota: [&mut u32; Q],
    lifecycle: &mut L,
    exchange: Option<exchange::Id<C, u64>>,
) {
    const {
        assert!(Q <= 1);
    }
    member.discard();
    *active = Activity::default();
    for credit in quota {
        *credit += 1;
    }
    if let Some(exchange) = exchange {
        if STAGED {
            task_ready::<_, _, false, 0>(lifecycle, exchange);
        } else {
            lifecycle.observe(life::Event::TaskCancelled(exchange));
        }
        exchange.retire(lifecycle, life::Outcome::Cancelled);
    }
}
