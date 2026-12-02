use crate::{
    conn, frame,
    manifold::{
        self,
        owners::Projection,
        server::{
            self, InputWork, deadline, deadline::state::State, failure,
            session::{self, finish},
        },
    },
};
use core::marker::PhantomData;
use dope::core::driver::schedule::{clock, ready};
use dope_quic::{
    conn::{id, scope},
    stream::{self, release},
    wire::stream::Id,
};
use o3::buffer::segments;
use o3::mem::slot;
use std::convert::Infallible;
use std::{
    mem::{MaybeUninit, align_of, size_of},
    num::NonZero,
    ops::ControlFlow,
    pin::Pin,
    ptr,
};

use sark_core::{
    body::{self, credit},
    deadline::timeline,
    decode::incoming::{self, Incoming as _},
    duplex::input::PushError,
    life,
    manifold::{stream::Boundary, task::response},
};

use sark_http::{
    field::metadata::{block, section::rules},
    payload::response::{Method, status::Code},
};

use crate::manifold::{
    encoder,
    requests::{
        self, Error,
        book::input::Push,
        duplex,
        entries::{self, Entry, Occupied, Payload, live::Input},
        exchange,
    },
};

// The caller retains the selected native slot. Its repr(u8) variant has this
// exact payload type, and its independent tag has already been retired.
pub(in crate::manifold) unsafe fn vacant<'a, T>(tag: *mut u8) -> slot::raw::Vacant<'a, T> {
    let value = unsafe { ptr::addr_of_mut!((*tag.cast::<Payload<MaybeUninit<T>>>()).value) };
    unsafe { slot::raw::Vacant::new(&mut *value) }
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    O: credit::Origin,
    const ID: u8,
> Input<'a, 'd, A, M, O, ID>
{
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        // SAFETY: identity and the map key are disjoint from the input payload.
        let identity = unsafe { ptr::addr_of!((*self.slot).identity).read() };
        requests::Id::from_entry(identity, self.live.entry.key())
    }

    pub(in crate::manifold) fn reserved(
        reserved: entries::Reserved<'a, 'd, A, M, ID>,
        ledger: &credit::raw::Ledger<'_, O>,
    ) -> (Self, credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>) {
        let mut live = reserved.entry;
        let slot = ptr::from_mut(live.entry.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        // Reserved owns no payload; its empty discriminant remains until publication.
        // The native head owner admits the method before issuing this account loan.
        // Reserved admits the entire enum payload without an initialized owner.
        let payload = unsafe {
            ptr::addr_of_mut!((*place.cast::<Payload<MaybeUninit<A::Incoming>>>()).value)
        };
        let input = unsafe { ledger.bind_mut(&mut *payload) };
        (
            Self {
                live,
                slot,
                origin: PhantomData,
            },
            input,
        )
    }

    pub fn initialize_duplex<'scope, 'env, R, S, Q, L, D, B, const FAMILY: usize>(
        self,
        vacant: credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
        head: <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
            sark_http::field::metadata::section::storage::Bytes,
        >,
        length: Option<usize>,
        boundary: Boundary,
        app: &'env S,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        segments: &o3::buffer::segments::raw::Header<
            o3::buffer::storage::NonEmpty<
                o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
            >,
        >,
    ) -> server::Outcome
    where
        'd: 'env,
        R: sark_core::duplex::Route<'env, S, Request = Q>,
        R::Session: sark_core::duplex::Session<'d>,
        Q: sark_core::route::Schema
            + for<'value> sark_core::route::Project<
                'd,
                &'value mut <<Q as sark_core::route::Schema>::Body as body::Buffer<'d>>::Ready<
                    'static,
                >,
                std::convert::Infallible,
            >,
        Q::Body: body::Buffer<'d>,
        A: sark_core::duplex::Construct<R::Session, FAMILY, Output = A::Duplex>,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        if matches!(length, Some(1..)) {
            drop(head);
            return self.status(
                vacant.into_vacant(),
                sark_http::payload::response::status::Code::BAD_REQUEST,
                &mut native,
            );
        }
        let session = {
            let view = <Q::Head as sark_core::request::raw::Projection<Q>>::borrow(&head);
            let mut input: <Q::Body as body::Buffer<'d>>::Ready<'static> =
                <Q::Body as body::Buffer<'d>>::empty_at(&[]);
            match <Q as sark_core::route::Project<
                'd,
                &mut <Q::Body as body::Buffer<'d>>::Ready<'static>,
                std::convert::Infallible,
            >>::try_view::<&[u8]>(&view, &mut input)
            {
                Ok(view) => Ok(R::open::<
                    &[u8],
                    &mut <Q::Body as body::Buffer<'d>>::Ready<'static>,
                    std::convert::Infallible,
                >(view, app)),
                Err(error) => Err(<Q as sark_core::route::Project<
                    'd,
                    &mut <Q::Body as body::Buffer<'d>>::Ready<'static>,
                    std::convert::Infallible,
                >>::reject(error)),
            }
        };
        drop(head);
        match session {
            Ok(session) => self.duplex(
                vacant.into_vacant(),
                <A as sark_core::duplex::Construct<R::Session, FAMILY>>::construct(session),
                boundary,
                native,
                segments,
            ),
            Err(error) => self.status(vacant.into_vacant(), error.status(), &mut native),
        }
    }

    /// # Safety
    /// The tags select the exact Task layouts inside this incoming vacancy.
    pub unsafe fn initialize_task<'scope, R, T: Copy, L, D, B>(
        self,
        mut vacant: credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
        start: body::admit::Start,
        head: <R::Head as sark_core::request::raw::Projection<R>>::Data<
            sark_http::field::metadata::section::storage::Bytes,
        >,
        ids: &sark_http::request::Seq<'d>,
        open_tag: T,
        finished_tag: T,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> server::Outcome
    where
        R: sark_core::route::Own<'d, (), Infallible>,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = match ids.try_next() {
            Ok(id) => id,
            Err(_) => {
                drop(head);
                self.reserve(vacant.into_vacant());
                return server::Outcome::Reject(crate::frame::ErrorCode::ExcessiveLoad);
            }
        };
        let fields = match R::fields(
            <R::Head as sark_core::request::raw::Projection<R>>::retain(head),
            id,
        ) {
            Ok(fields) => fields,
            Err(error) => {
                return self.status(vacant.into_vacant(), R::reject(error).status(), &mut native);
            }
        };
        let pointer = vacant.as_mut_ptr().cast::<A::Incoming>();
        let open_layout = pointer
            .cast::<sark_core::decode::incoming::raw::Buffered<
                T,
                R::Fields,
                body::Body<'d, R::Codec, (), Infallible>,
                sark_http::request::Id<'d>,
            >>()
            .as_ptr();
        let finished_layout = pointer
            .cast::<sark_core::decode::incoming::raw::Buffered<
                T,
                R::Fields,
                body::Body<'d, R::Codec, (), Infallible, body::admit::Finished>,
                sark_http::request::Id<'d>,
            >>()
            .as_ptr();
        let id_out = unsafe { ptr::addr_of_mut!((*open_layout).prefix) };
        let fields_out = unsafe { ptr::addr_of_mut!((*open_layout).head) };
        let open: *mut MaybeUninit<body::Body<'d, R::Codec, (), Infallible>> =
            unsafe { ptr::addr_of_mut!((*open_layout).body).cast() };
        let finished: *mut MaybeUninit<
            body::Body<'d, R::Codec, (), Infallible, body::admit::Finished>,
        > = unsafe { ptr::addr_of_mut!((*finished_layout).body).cast() };
        let tag = unsafe { ptr::addr_of_mut!((*open_layout).tag) };
        let context = <R::Codec as body::Codec<'d>>::context(id);
        let initialized = match start {
            body::admit::Start::Open(track) => body::Body::start(
                unsafe { slot::raw::Vacant::new(&mut *open) },
                context,
                Default::default(),
                track,
            )
            .map(|value| {
                drop(value.into_uninit());
                open_tag
            }),
            body::admit::Start::Finished(track) => body::Body::empty(
                unsafe { slot::raw::Vacant::new(&mut *finished) },
                context,
                track,
            )
            .map(|value| {
                drop(value.into_uninit());
                finished_tag
            }),
        };
        let value = match initialized {
            Ok(value) => value,
            Err(error) => {
                let code = <R::Codec as body::Codec<'d>>::reject_init(&error).status();
                drop(error);
                drop(fields);
                return self.status(vacant.into_vacant(), code, &mut native);
            }
        };
        // SAFETY: the body is initialized; these disjoint fields complete its selected variant.
        unsafe {
            id_out.write(id);
            fields_out.write(fields);
            tag.write(value);
        }
        let input = unsafe { vacant.project(pointer).into_slot() };
        let _ = self.wait(input, InputWork::PollRequired);
        server::Outcome::Done
    }

    /// # Safety
    /// This original incoming vacancy owns both complete tag-first layouts.
    /// The caller retains the root and initializes the head and tag before publication.
    unsafe fn seed_buffered<'loan, T: Copy, H, C: body::Buffer<'d>>(
        mut input: credit::raw::Loan<&'loan mut MaybeUninit<A::Incoming>, O>,
        start: body::admit::Start,
    ) -> ControlFlow<
        credit::raw::Loan<
            slot::Occupied<'loan, body::Body<'d, C, (), Infallible, body::admit::Buffered>>,
            O,
        >,
        credit::raw::Loan<slot::Occupied<'loan, body::Body<'d, C, (), Infallible>>, O>,
    > {
        const {
            assert!(
                size_of::<A::Incoming>()
                    >= size_of::<
                        sark_core::decode::incoming::raw::Buffered<
                            T,
                            H,
                            body::Body<'d, C, (), Infallible>,
                        >,
                    >()
            );
            assert!(
                align_of::<A::Incoming>()
                    >= align_of::<
                        sark_core::decode::incoming::raw::Buffered<
                            T,
                            H,
                            body::Body<'d, C, (), Infallible>,
                        >,
                    >()
            );
            assert!(
                size_of::<A::Incoming>()
                    >= size_of::<
                        sark_core::decode::incoming::raw::Buffered<
                            T,
                            H,
                            body::Body<'d, C, (), Infallible, body::admit::Buffered>,
                        >,
                    >()
            );
            assert!(
                align_of::<A::Incoming>()
                    >= align_of::<
                        sark_core::decode::incoming::raw::Buffered<
                            T,
                            H,
                            body::Body<'d, C, (), Infallible, body::admit::Buffered>,
                        >,
                    >()
            );
        }
        let pointer = input.as_mut_ptr();
        match start {
            body::admit::Start::Open(track) => {
                let layout = pointer
                    .cast::<sark_core::decode::incoming::raw::Buffered<
                        T,
                        H,
                        body::Body<'d, C, (), Infallible>,
                    >>()
                    .as_ptr();
                let destination = unsafe { ptr::addr_of_mut!((*layout).body) };
                let value = match body::Body::start(
                    unsafe { slot::raw::Vacant::new(&mut *destination.cast::<MaybeUninit<_>>()) },
                    (),
                    Default::default(),
                    track,
                ) {
                    Ok(value) => value,
                    Err(never) => match never {},
                };
                let mut value = core::mem::ManuallyDrop::new(value.into_uninit());
                let destination =
                    unsafe { std::ptr::NonNull::new_unchecked(value.get_mut().as_mut_ptr()) };
                ControlFlow::Continue(unsafe { input.project(destination).into_slot() })
            }
            body::admit::Start::Finished(track) => {
                let layout = pointer
                    .cast::<sark_core::decode::incoming::raw::Buffered<
                        T,
                        H,
                        body::Body<'d, C, (), Infallible, body::admit::Buffered>,
                    >>()
                    .as_ptr();
                let destination = unsafe { ptr::addr_of_mut!((*layout).body) };
                let value = body::empty(
                    unsafe { slot::raw::Vacant::new(&mut *destination.cast::<MaybeUninit<_>>()) },
                    track,
                );
                let mut value = core::mem::ManuallyDrop::new(value.into_uninit());
                let destination =
                    unsafe { std::ptr::NonNull::new_unchecked(value.get_mut().as_mut_ptr()) };
                ControlFlow::Break(unsafe { input.project(destination).into_slot() })
            }
        }
    }

    /// # Safety
    /// The tag selects the exact Buffered layout inside this incoming vacancy.
    pub unsafe fn initialize_buffered<'scope, R, S, Q, T: Copy, L, D, B>(
        self,
        mut vacant: credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
        start: body::admit::Start,
        head: <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
            sark_http::field::metadata::section::storage::Bytes,
        >,
        open_tag: T,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> server::Outcome
    where
        R: sark_core::manifold::Route<
                S,
                Request = Q,
                Kind = sark_http::payload::response::dispatch::Sync,
                Stream<'d> = sark_http::payload::response::dispatch::Never,
            > + for<'value> sark_core::manifold::Invoke<
                'd,
                S,
                &'value mut <Q::Body as body::Codec<'d>>::Output<(), Infallible>,
                std::convert::Infallible,
            >,
        Q: sark_core::route::Schema,
        Q::Body: body::Buffer<'d>,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let pointer = vacant.as_mut_ptr().cast::<A::Incoming>();
        match unsafe {
            Self::seed_buffered::<
                T,
                <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                    sark_http::field::metadata::section::storage::Bytes,
                >,
                Q::Body,
            >(vacant.reborrow(), start)
        } {
            ControlFlow::Continue(body) => {
                let layout = pointer
                    .cast::<sark_core::decode::incoming::raw::Buffered<
                        T,
                        <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                            sark_http::field::metadata::section::storage::Bytes,
                        >,
                        body::Body<'d, Q::Body, (), Infallible>,
                    >>()
                    .as_ptr();
                // Only the body is initialized. These disjoint writes complete the variant.
                unsafe {
                    ptr::addr_of_mut!((*layout).head).write(head);
                    ptr::addr_of_mut!((*layout).tag).write(open_tag);
                }
                let input = unsafe { body.project(pointer) };
                let _ = self.wait(input, InputWork::NeedInput);
                server::Outcome::Done
            }
            ControlFlow::Break(body) => unsafe {
                self.response_body::<true, R, S, Q, (), L, D, B>(
                    body,
                    head,
                    app,
                    (),
                    ledger,
                    native,
                )
            },
        }
    }

    /// # Safety
    /// The two tags name this request's generated Open and credited Ready variants.
    pub unsafe fn initialize_stream<Q, T: Copy>(
        self,
        mut vacant: credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
        start: body::admit::Start,
        head: <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
            sark_http::field::metadata::section::storage::Bytes,
        >,
        open_tag: T,
        ready_tag: T,
    ) -> server::Outcome
    where
        Q: sark_core::route::Schema,
        Q::Body: body::Buffer<'d>,
    {
        let pointer = vacant.as_mut_ptr().cast::<A::Incoming>();
        let (input, work) = match unsafe {
            Self::seed_buffered::<
                T,
                <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                    sark_http::field::metadata::section::storage::Bytes,
                >,
                Q::Body,
            >(vacant.reborrow(), start)
        } {
            ControlFlow::Continue(body) => {
                let layout = pointer
                    .cast::<sark_core::decode::incoming::raw::Buffered<
                        T,
                        <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                            sark_http::field::metadata::section::storage::Bytes,
                        >,
                        body::Body<'d, Q::Body, (), Infallible>,
                    >>()
                    .as_ptr();
                unsafe {
                    ptr::addr_of_mut!((*layout).head).write(head);
                    ptr::addr_of_mut!((*layout).tag).write(open_tag);
                }
                (unsafe { body.project(pointer) }, InputWork::NeedInput)
            }
            ControlFlow::Break(body) => {
                let layout = pointer
                    .cast::<sark_core::decode::incoming::raw::Buffered<
                        T,
                        <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                            sark_http::field::metadata::section::storage::Bytes,
                        >,
                        body::Body<'d, Q::Body, (), Infallible, body::admit::Buffered>,
                    >>()
                    .as_ptr();
                unsafe {
                    ptr::addr_of_mut!((*layout).head).write(head);
                    ptr::addr_of_mut!((*layout).tag).write(ready_tag);
                }
                (unsafe { body.project(pointer) }, InputWork::PollRequired)
            }
        };
        let _ = self.wait(input, work);
        server::Outcome::Done
    }

    /// # Safety
    /// The selected fields and tags belong to this exact generated task receiver.
    pub unsafe fn push_task<'scope, C: body::Codec<'d> + 'a, T: Copy, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        open: std::ptr::NonNull<body::Body<'d, C, (), Infallible>>,
        finished: *mut MaybeUninit<body::Body<'d, C, (), Infallible, body::admit::Finished>>,
        tag: *mut T,
        finished_tag: T,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), Infallible>>,
        boundary: Boundary,
        request: credit::Limits,
        connection: credit::Limits,
    ) -> Option<InputWork>
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let result = {
            let mut event = native.life.body(sark_core::life::exchange::Id::new(
                native.handle,
                self.id().stream_id(),
            ));
            let root = native.h3.h3.ingress.segments.get();
            // SAFETY: this sole receiver and DATA were issued by this connection's ingress root.
            unsafe {
                body::Body::push_fixed(
                    &mut input.reborrow().project(open),
                    ledger,
                    &mut event,
                    source,
                    root,
                    request,
                    connection,
                )
            }
        };
        match result {
            Ok(()) => {
                let input = match boundary {
                    Boundary::More => input,
                    Boundary::End => {
                        match unsafe { Self::close_task(input, open, finished, tag, finished_tag) }
                        {
                            Ok(input) => input,
                            Err(failed) => {
                                let (input, error) = failed.into_parts();
                                let code = server::body_error_code(&error);
                                self.push_failed(input, ledger, native, error, code);
                                return None;
                            }
                        }
                    }
                };
                Some(self.received(input, InputWork::PollRequired))
            }
            Err(body::flow::PushError::Body(error)) => {
                let code = server::body_error_code(&error);
                self.push_failed(input, ledger, native, error, code);
                None
            }
            Err(body::flow::PushError::Codec(error)) => {
                let code = server::reject_error_code(C::reject_join(error.error()));
                self.push_failed(input, ledger, native, error, code);
                None
            }
        }
    }

    pub fn push_finished<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), Infallible>>,
    ) -> Option<InputWork>
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        drop(source);
        let error = body::Error::InputFinished;
        let code = server::body_error_code(&error);
        self.push_failed(input, ledger, native, error, code);
        None
    }

    /// # Safety
    /// The body pointer selects this exact generated buffered receiver.
    pub unsafe fn push_buffered<'scope, C: body::Buffer<'d>, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        body: std::ptr::NonNull<body::Body<'d, C, (), Infallible>>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), Infallible>>,
        request: credit::Limits,
        connection: credit::Limits,
    ) -> Option<InputWork>
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let result = {
            let mut event = native.life.body(sark_core::life::exchange::Id::new(
                native.handle,
                self.id().stream_id(),
            ));
            let root = native.h3.h3.ingress.segments.get();
            // SAFETY: this sole receiver and DATA were issued by this connection's ingress root.
            unsafe {
                body::Body::join(
                    &mut input.reborrow().project(body),
                    ledger,
                    &mut event,
                    source,
                    root,
                    request,
                    connection,
                )
            }
        };
        match result {
            Ok(()) => Some(self.received(input, InputWork::NeedInput)),
            Err(body::flow::PushError::Body(error)) => {
                let code = server::body_error_code(&error);
                self.push_failed(input, ledger, native, error, code);
                None
            }
            Err(body::flow::PushError::Codec(error)) => {
                let code =
                    server::reject_error_code(<C as body::Buffer<'d>>::reject_join(error.error()));
                self.push_failed(input, ledger, native, error, code);
                None
            }
        }
    }

    /// # Safety
    /// The selected fields and tags belong to this exact generated task receiver.
    pub unsafe fn finish_task<'scope, C: body::Codec<'d> + 'a, T: Copy, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        open: std::ptr::NonNull<body::Body<'d, C, (), Infallible>>,
        finished: *mut MaybeUninit<body::Body<'d, C, (), Infallible, body::admit::Finished>>,
        tag: *mut T,
        finished_tag: T,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        match unsafe { Self::close_task(input, open, finished, tag, finished_tag) } {
            Ok(input) => {
                let _ = self.wait(input, InputWork::PollRequired);
            }
            Err(failed) => {
                let (input, error) = failed.into_parts();
                self.finish_failed(input, ledger, native, error);
            }
        }
    }

    /// # Safety
    /// The selected open and finished layouts share this incoming owner and its untouched fields.
    unsafe fn close_task<C: body::Codec<'d> + 'a, T: Copy>(
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        open: std::ptr::NonNull<body::Body<'d, C, (), Infallible>>,
        finished: *mut MaybeUninit<body::Body<'d, C, (), Infallible, body::admit::Finished>>,
        tag: *mut T,
        finished_tag: T,
    ) -> Result<
        credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        o3::mem::Rejected<credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>, body::Error>,
    > {
        let pointer = input.as_mut_ptr();
        let body = unsafe { input.project(open) };
        match unsafe { body::Body::close_at(body, finished) } {
            Ok(body) => {
                unsafe { tag.write(finished_tag) };
                Ok(unsafe { body.project(pointer) })
            }
            Err(failed) => {
                let (body, error) = failed.into_parts();
                Err(o3::mem::Rejected::new(
                    unsafe { body.project(pointer) },
                    error,
                ))
            }
        }
    }

    /// # Safety
    /// The pointers select the initialized head and open body of this exact incoming root.
    pub unsafe fn finish_buffered<'scope, R, S, Q, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        head: *mut <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
            sark_http::field::metadata::section::storage::Bytes,
        >,
        open: std::ptr::NonNull<body::Body<'d, Q::Body, (), Infallible>>,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) where
        R: sark_core::manifold::Route<
                S,
                Request = Q,
                Kind = sark_http::payload::response::dispatch::Sync,
                Stream<'d> = sark_http::payload::response::dispatch::Never,
            > + for<'value> sark_core::manifold::Invoke<
                'd,
                S,
                &'value mut <Q::Body as body::Codec<'d>>::Output<(), Infallible>,
                std::convert::Infallible,
            >,
        Q: sark_core::route::Schema,
        Q::Body: body::Buffer<'d>,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        const {
            assert!(
                size_of::<body::Body<'d, Q::Body, (), Infallible, body::admit::Buffered>>()
                    <= size_of::<body::Body<'d, Q::Body, (), Infallible>>()
            );
            assert!(
                align_of::<body::Body<'d, Q::Body, (), Infallible, body::admit::Buffered>>()
                    <= align_of::<body::Body<'d, Q::Body, (), Infallible>>()
            );
        }
        let pointer = input.as_mut_ptr();
        let body = unsafe { input.project(open) };
        let output = open
            .as_ptr()
            .cast::<MaybeUninit<body::Body<'d, Q::Body, (), Infallible, body::admit::Buffered>>>();
        match unsafe { body::Body::into_body_at(body, output) } {
            Ok(body) => {
                let head = unsafe { head.read() };
                unsafe {
                    self.response_body::<false, R, S, Q, (), L, D, B>(
                        body,
                        head,
                        app,
                        (),
                        ledger,
                        native,
                    );
                }
            }
            Err(failed) => {
                let (body, error) = failed.into_parts();
                let input = unsafe { body.project(pointer) };
                self.finish_failed(input, ledger, native, error);
            }
        }
    }

    /// # Safety
    /// The selected Open product and the Ready tag belong to this exact incoming root.
    pub unsafe fn end_stream<'scope, Q, T: Copy, L, D, B>(
        self,
        input: credit::raw::Loan<
            slot::Occupied<
                'a,
                sark_core::decode::incoming::raw::Buffered<
                    T,
                    <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                        sark_http::field::metadata::section::storage::Bytes,
                    >,
                    body::Body<'d, Q::Body, (), Infallible>,
                >,
            >,
            O,
        >,
        ready_tag: T,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) where
        Q: sark_core::route::Schema,
        Q::Body: body::Buffer<'d>,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        const {
            assert!(
                size_of::<A::Incoming>()
                    >= size_of::<
                        sark_core::decode::incoming::raw::Buffered<
                            T,
                            <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                                sark_http::field::metadata::section::storage::Bytes,
                            >,
                            body::Body<'d, Q::Body, (), Infallible, body::admit::Buffered>,
                        >,
                    >()
            );
            assert!(
                align_of::<A::Incoming>()
                    >= align_of::<
                        sark_core::decode::incoming::raw::Buffered<
                            T,
                            <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                                sark_http::field::metadata::section::storage::Bytes,
                            >,
                            body::Body<'d, Q::Body, (), Infallible, body::admit::Buffered>,
                        >,
                    >()
            );
        }
        // Obtain the complete successor address from the original native allocation.
        let incoming = unsafe {
            std::ptr::NonNull::new_unchecked(
                ptr::addr_of_mut!(
                    (*ptr::addr_of_mut!((*self.slot).entry)
                        .cast::<Payload<MaybeUninit<A::Incoming>>>())
                    .value
                )
                .cast::<A::Incoming>(),
            )
        };
        let ready = incoming
            .cast::<sark_core::decode::incoming::raw::Buffered<
                T,
                <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                    sark_http::field::metadata::section::storage::Bytes,
                >,
                body::Body<'d, Q::Body, (), Infallible, body::admit::Buffered>,
            >>()
            .as_ptr();
        let mut input = core::mem::ManuallyDrop::new(input.into_uninit());
        let open = input
            .as_mut_ptr()
            .cast::<sark_core::decode::incoming::raw::Buffered<
                T,
                <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                    sark_http::field::metadata::section::storage::Bytes,
                >,
                body::Body<'d, Q::Body, (), Infallible>,
            >>()
            .as_ptr();
        let head: slot::Occupied<
            '_,
            <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                sark_http::field::metadata::section::storage::Bytes,
            >,
        > = unsafe {
            slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*open).head).cast::<MaybeUninit<_>>())
                .assume_init()
        };
        let body = unsafe {
            ledger
                .bind_mut(&mut *ptr::addr_of_mut!((*open).body))
                .into_slot()
        };
        // into_body_at consumes every old receiver field before writing the new body.
        // repr(C) places each body after the same tag/head fields, so the retained
        // head loan is disjoint from both body layouts.
        match unsafe { body::Body::into_body_at(body, ptr::addr_of_mut!((*ready).body).cast()) } {
            Ok(body) => {
                let head = head.into_inner();
                unsafe {
                    ptr::addr_of_mut!((*ready).head).write(head);
                    ptr::addr_of_mut!((*ready).tag).write(ready_tag);
                }
                let input = unsafe { body.project(incoming) };
                let _ = self.wait(input, InputWork::PollRequired);
            }
            Err(failed) => {
                let (body, error) = failed.into_parts();
                drop(head.into_uninit());
                // The failed conversion retained the exact Open body and head.
                let input = unsafe { body.project(incoming) };
                self.finish_failed(input, ledger, native, error);
            }
        }
    }

    /// # Safety
    /// The product is this root's initialized Ready variant.
    pub unsafe fn reply_stream<'scope, R, S, Q, T: Copy, Storage, L, D, B>(
        self,
        input: credit::raw::Loan<
            slot::Occupied<
                'a,
                sark_core::decode::incoming::raw::Buffered<
                    T,
                    <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                        sark_http::field::metadata::section::storage::Bytes,
                    >,
                    body::Body<'d, Q::Body, (), Infallible, body::admit::Buffered>,
                >,
            >,
            O,
        >,
        app: &S,
        storage: Storage,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        R: sark_core::manifold::Route<S, Request = Q>
            + for<'value> sark_core::manifold::Invoke<
                'd,
                S,
                &'value mut <Q::Body as body::Codec<'d>>::Output<(), Infallible>,
                std::convert::Infallible,
            >,
        Storage: sark_core::manifold::task::response::StreamSlot<R::Stream<'d>, Owner = ()>,
        Q: sark_core::route::Schema,
        Q::Body: body::Buffer<'d>,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let (head, body) = incoming::raw::Buffered::take(input);
        unsafe {
            self.response_body::<false, R, S, Q, Storage, L, D, B>(
                body, head, app, storage, ledger, native,
            );
        }
        ControlFlow::Break(())
    }

    /// # Safety
    /// The product is this root's initialized Ready variant and uses the supplied task scope.
    pub unsafe fn respond_streaming<
        'scope,
        'brand,
        R,
        S,
        Q,
        T: Copy,
        Case,
        L,
        D,
        B,
        const N: usize,
    >(
        mut self,
        input: credit::raw::Loan<
            slot::Occupied<
                'a,
                sark_core::decode::incoming::raw::Buffered<
                    T,
                    <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
                        sark_http::field::metadata::section::storage::Bytes,
                    >,
                    body::Body<'d, Q::Body, (), Infallible, body::admit::Buffered>,
                >,
            >,
            O,
        >,
        app: &S,
        storage: server::task::Streams<'_, 'brand, 'd, A::Queued, Case, ID, N>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        R: sark_core::manifold::Route<S, Request = Q>
            + for<'value> sark_core::manifold::Invoke<
                'd,
                S,
                &'value mut <Q::Body as body::Codec<'d>>::Output<(), Infallible>,
                std::convert::Infallible,
            >,
        A: server::Application<
                'd,
                ID,
                Task = dope::core::executor::task::storage::fixed::schedule::Id<
                    'brand,
                    'd,
                    dope::core::driver::route::KeyTag<ID>,
                >,
            >,
        Case: dope::core::executor::task::storage::fixed::schedule::selected::Variant<
                A::Queued,
                Value = sark_core::manifold::task::Body<Case, R::Stream<'d>>,
            >,
        Q: sark_core::route::Schema,
        Q::Body: body::Buffer<'d>,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let (head, body) = incoming::raw::Buffered::take(input);
        let body = {
            let mut evidence = native.evidence(&self);
            body::Body::admit_at(body, ledger, &mut evidence)
        };
        let mut initial =
            encoder::Initial::new(sark_core::manifold::task::response::State::Complete(
                sark_core::life::Outcome::Completed,
            ));
        let response = self.encode_body::<R, S, Q, _, L, D, B>(
            body,
            head,
            app,
            storage,
            &mut native,
            &mut initial,
        );
        // Response construction consumed every initialized input field.
        let pointer = unsafe {
            ptr::addr_of_mut!((*self.slot).entry).cast::<Payload<MaybeUninit<A::Incoming>>>()
        };
        let vacant =
            unsafe { ledger.bind_mut(&mut *ptr::addr_of_mut!((*pointer).value)) }.into_vacant();
        let response = match response {
            Ok((reply, stored)) => match stored.map_err(|error| {
                server::reject_error_code(
                    sark_core::manifold::task::Error::Admission(error).rejection(),
                )
            }) {
                Ok(Some((task, mut entry, quota))) => {
                    let id = self.id();
                    let flow = sark_core::life::exchange::Id::new(native.handle, id.stream_id());
                    native
                        .life
                        .observe(sark_core::life::Event::TaskAdmitted(flow));
                    native
                        .life
                        .observe(sark_core::life::Event::TaskPollReady(flow));
                    drop(vacant);
                    let place = unsafe { ptr::addr_of_mut!((*self.slot).entry) };
                    let target = unsafe { self::vacant(place.cast::<u8>()) };
                    let owner = initial.install(reply, target);
                    let mut cancellation_error = None;
                    if cancelled(
                        native.h3.ingress().cancelled(
                            native.conn,
                            id.stream_id(),
                            native.life,
                            native.handle,
                        ),
                        &mut cancellation_error,
                    ) {
                        let _ = sark_core::manifold::task::cancel(entry, quota);
                        drop(task);
                        encoder::Pending::discard(owner, native.h3.h3_mut(), id);
                        finish_response(
                            self.live,
                            native.h3,
                            native.deadline,
                            native.life,
                            native.conn,
                            native.handle,
                            native.now,
                            id,
                            false,
                            Ok(sark_core::life::Outcome::Cancelled),
                            cancellation_error,
                        );
                        return ControlFlow::Break(());
                    }
                    let outcome = match send(
                        owner,
                        native.h3,
                        native.deadline,
                        native.life,
                        native.handle,
                        native.now,
                        id,
                    ) {
                        Ok(ControlFlow::Break(owner)) => {
                            drop(owner.into_uninit());
                            unsafe {
                                ptr::addr_of_mut!(
                                    (*place.cast::<Payload<encoder::Pending<'d, M>, A::Task>>())
                                        .other
                                )
                                .write(task);
                                place.cast::<Entry>().write(Entry::Initial((), ()));
                            }
                            drop(entry);
                            self.live.queue::<true, false>();
                            return ControlFlow::Break(());
                        }
                        Ok(ControlFlow::Continue(
                            sark_core::manifold::task::response::State::Streaming,
                        )) => {
                            entry.value().clear_held();
                            entry.wake();
                            unsafe {
                                place.write(Entry::Streaming(task));
                            }
                            self.live.idle();
                            return ControlFlow::Break(());
                        }
                        Ok(ControlFlow::Continue(
                            sark_core::manifold::task::response::State::Complete(outcome),
                        )) => Ok(outcome),
                        Err(code) => Err(code),
                    };
                    let _ = sark_core::manifold::task::cancel(entry, quota);
                    drop(task);
                    finish_response(
                        self.live,
                        native.h3,
                        native.deadline,
                        native.life,
                        native.conn,
                        native.handle,
                        native.now,
                        id,
                        false,
                        outcome,
                        cancellation_error,
                    );
                    return ControlFlow::Break(());
                }
                Ok(None) => Ok(reply),
                Err(code) => {
                    native
                        .h3
                        .h3_mut()
                        .reply()
                        .discard_initial(self.id().target());
                    drop(reply);
                    Err(Ok(code))
                }
            },
            Err(error) => Err(error),
        };
        self.response(vacant, initial, response, native);
        ControlFlow::Break(())
    }

    unsafe fn response_body<'scope, const INITIAL: bool, R, S, Q, Storage, L, D, B>(
        self,
        body: credit::raw::Loan<
            slot::Occupied<'_, body::Body<'d, Q::Body, (), Infallible, body::admit::Buffered>>,
            O,
        >,
        head: <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
            sark_http::field::metadata::section::storage::Bytes,
        >,
        app: &S,
        storage: Storage,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> server::Outcome
    where
        R: sark_core::manifold::Route<S, Request = Q>
            + for<'value> sark_core::manifold::Invoke<
                'd,
                S,
                &'value mut <Q::Body as body::Codec<'d>>::Output<(), Infallible>,
                std::convert::Infallible,
            >,
        Storage: sark_core::manifold::task::response::StreamSlot<R::Stream<'d>, Owner = ()>,
        Q: sark_core::route::Schema,
        Q::Body: body::Buffer<'d>,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let body = {
            let mut evidence = native.evidence(&self);
            body::Body::admit_at(body, ledger, &mut evidence)
        };
        let mut initial =
            encoder::Initial::new(sark_core::manifold::task::response::State::Complete(
                sark_core::life::Outcome::Completed,
            ));
        let response = self
            .encode_body::<R, S, Q, Storage, L, D, B>(
                body,
                head,
                app,
                storage,
                &mut native,
                &mut initial,
            )
            .map(|(reply, ())| reply);
        // Response construction consumed every initialized input field.
        let pointer = unsafe {
            ptr::addr_of_mut!((*self.slot).entry).cast::<Payload<MaybeUninit<A::Incoming>>>()
        };
        let vacant =
            unsafe { ledger.bind_mut(&mut *ptr::addr_of_mut!((*pointer).value)) }.into_vacant();
        if INITIAL {
            self.head_response(vacant, initial, response, native)
        } else {
            self.response(vacant, initial, response, native);
            server::Outcome::Done
        }
    }

    fn encode_body<'scope, 'body, R, S, Q, Storage, L, D, B>(
        &self,
        body: slot::Occupied<
            'body,
            body::Body<
                'd,
                Q::Body,
                (),
                Infallible,
                body::admit::Buffered,
                <Q::Body as body::Buffer<'d>>::Parts,
            >,
        >,
        head: <Q::Head as sark_core::request::raw::Projection<Q>>::Data<
            sark_http::field::metadata::section::storage::Bytes,
        >,
        app: &S,
        storage: Storage,
        native: &mut server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        initial: &mut encoder::Initial<M>,
    ) -> Result<
        (crate::conn::io::replies::Pending<'d>, Storage::Owner),
        Result<crate::frame::ErrorCode, crate::conn::Error>,
    >
    where
        R: sark_core::manifold::Route<S, Request = Q>
            + for<'value> sark_core::manifold::Invoke<
                'd,
                S,
                &'value mut <Q::Body as body::Codec<'d>>::Output<(), Infallible>,
                std::convert::Infallible,
            >,
        Storage: sark_core::manifold::task::response::StreamSlot<R::Stream<'d>>,
        Q: sark_core::route::Schema,
        'd: 'body,
        Q::Body: body::Buffer<'d> + 'body,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        match native.response_ready(self) {
            Err(code) => {
                native.close(code);
                drop(head);
                drop(body);
                Err(Ok(code))
            }
            Ok(()) => match body::flow::raw::complete::<Q::Body, (), Infallible>(body) {
                Ok(mut value) => {
                    let response = native.encoder(self, initial).dispatch::<R, S, _, Storage>(
                        head,
                        core::borrow::BorrowMut::borrow_mut(&mut value),
                        app,
                        storage,
                    );
                    drop(value);
                    response
                }
                Err(failed) => {
                    let (body, error) = failed.into_parts();
                    let code = server::reject_error_code(
                        <Q::Body as body::Buffer<'d>>::reject_buffered(&error),
                    );
                    drop(head);
                    drop(body);
                    Err(Ok(code))
                }
            },
        }
    }

    /// # Safety
    /// Body points to the selected open field inside this initialized incoming owner.
    pub unsafe fn poll_open<'scope, C: body::Codec<'d>, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        body: ptr::NonNull<body::Body<'d, C, (), Infallible>>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        budget: NonZero<usize>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let progress = {
            let mut evidence = native.evidence(&self);
            body::Body::step_open(
                unsafe { input.reborrow().project(body) },
                ledger,
                &mut evidence,
                budget,
            )
        };
        match progress {
            std::task::Poll::Pending => {
                ControlFlow::Continue(self.wait(input, InputWork::PollRequired))
            }
            std::task::Poll::Ready(Ok(())) => {
                ControlFlow::Continue(self.wait(input, InputWork::NeedInput))
            }
            std::task::Poll::Ready(Err(error)) => {
                let code = server::reject_error_code(C::reject(&error));
                self.step_failed(input, ledger, native, error, code);
                ControlFlow::Break(())
            }
        }
    }

    /// # Safety
    /// The body and fields select this root's initialized task variant.
    pub unsafe fn poll_finished<
        'scope,
        'brand,
        'env,
        R,
        S,
        F,
        K,
        L,
        D,
        B,
        const ROUTE: usize,
        const N: usize,
    >(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        body: ptr::NonNull<body::Body<'d, R::Codec, (), Infallible, body::admit::Finished>>,
        fields: *mut R::Fields,
        id: *const sark_http::request::Id<'d>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
        tasks: Pin<
            &mut dope::core::executor::task::storage::scope::Scope<
                'brand,
                dope::core::executor::task::storage::fixed::schedule::Storage<
                    'd,
                    F,
                    dope::core::driver::route::KeyTag<ID>,
                    server::Handle<'d, ID>,
                    server::Handle<'d, ID>,
                >,
            >,
        >,
        quota: [&mut u32; N],
        maker: &K,
        state: &&'env S,
        timer: &dope::core::driver::schedule::clock::timer::Timer<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        'd: 'env,
        R: sark_core::route::Own<'d, (), Infallible>,
        F: sark_core::manifold::task::Place<'d, ROUTE, N>,
        K: Copy
            + FnOnce(
                (
                    R::Ready,
                    &'env S,
                    dope::core::driver::schedule::clock::timer::Timer<'d>,
                ),
            ) -> F::Future,
        A: server::Application<
                'd,
                ID,
                Task = dope::core::executor::task::storage::fixed::schedule::Id<
                    'brand,
                    'd,
                    dope::core::driver::route::KeyTag<ID>,
                >,
                Admission = dope::core::executor::task::storage::fixed::schedule::queue::Error<
                    server::Handle<'d, ID>,
                >,
            >,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        const {
            assert!(N <= 1);
        }
        let mut evidence = native.evidence(&self);
        let part = match body::Body::step_finished(
            unsafe { input.reborrow().project(body) },
            ledger,
            &mut evidence,
            budget,
        ) {
            std::task::Poll::Pending => {
                drop(evidence);
                return ControlFlow::Continue(self.wait(input, InputWork::PollRequired));
            }
            std::task::Poll::Ready(Err(error)) => {
                drop(evidence);
                let code = server::reject_error_code(<R::Codec as body::Codec<'d>>::reject(&error));
                self.step_failed(input, ledger, native, error, code);
                return ControlFlow::Break(());
            }
            std::task::Poll::Ready(Ok(part)) => part,
        };
        let vacant = input.into_uninit();
        let id = unsafe { id.read() };
        let fields = unsafe { fields.read() };
        // SAFETY: the root vacancy and ledger retain this exact initialized body.
        let body = unsafe { ledger.bind_mut(&mut *body.as_ptr()).into_slot() };
        let request = body::Body::request::<R, O, _>(body, part, fields, id, ledger, &mut evidence);
        drop(evidence);
        let target = self.target(native.connection());
        let owner = ready::task::owner::Owner::from(native.connection());
        if quota.first().is_some_and(|remaining| **remaining == 0) {
            drop(request);
            let error = sark_core::manifold::task::Error::Admission(
                dope::core::executor::task::storage::fixed::schedule::queue::Error::Task(
                    ready::task::Error::Capacity {
                        requested: NonZero::<usize>::MIN,
                        available: 0,
                    },
                ),
            );
            self.rejected(vacant, error, native);
            return ControlFlow::Break(());
        }
        let token = {
            let mut scope = tasks.scope();
            let admission = match scope.try_admit(owner, parent.into()) {
                Ok(admission) => admission,
                Err(error) => {
                    drop(request);
                    self.rejected(
                        vacant,
                        sark_core::manifold::task::Error::Admission(error),
                        native,
                    );
                    return ControlFlow::Break(());
                }
            };
            let future = (*maker)((request, *state, *timer));
            let token = F::insert(admission, future, id, target);
            for remaining in quota {
                *remaining -= 1;
            }
            token
        };
        self.active(vacant, token, native);
        ControlFlow::Break(())
    }

    pub fn target(&self, connection: id::Handle<id::Driver<'d>, ID>) -> server::Handle<'d, ID> {
        server::Handle::from_request(connection, self.id())
    }

    pub fn method(&self) -> sark_http::payload::response::Method {
        // SAFETY: method is independent of the one outstanding input payload loan.
        unsafe { ptr::addr_of!((*self.slot).method).read() }
    }

    pub fn response_ready<D: server::deadline::state::State<'d>>(
        &self,
        deadline: &mut D,
        now: dope::core::driver::schedule::clock::Moment<'d>,
    ) -> Result<(), crate::frame::ErrorCode> {
        D::transition(
            deadline,
            self.id(),
            sark_core::deadline::timeline::Transition::ResponseReady,
            now,
        )
        .map_err(server::deadline::code)
    }

    pub fn wait(
        mut self,
        input: credit::raw::Loan<slot::Occupied<'_, A::Incoming>, O>,
        work: InputWork,
    ) -> Option<requests::Id> {
        let id = self.id();
        drop(input.into_uninit());
        // SAFETY: the private constructor issues one input loan and this root
        // under one fresh account identity. This is that initialized payload.
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        match work {
            InputWork::NeedInput => {
                self.live.idle();
                Some(id)
            }
            InputWork::PollRequired => {
                self.live.queue::<false, true>();
                None
            }
        }
    }

    pub fn active<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
        task: A::Task,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        drop(input);
        let mut selected = self.live;
        selected.entry.get_mut().entry = Entry::Active(task);
        selected.idle();
        native.started(id);
    }

    pub fn rejected<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
        error: sark_core::manifold::task::Error<A::Admission>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        drop(input);
        let retained = !self.live.entry.get().finished;
        self.live.stop();
        native.task_rejected::<A>(id, retained, error);
    }

    fn send<const CLOSING: bool, L, D, B>(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
        initial: encoder::Initial<M>,
        reply: crate::conn::io::replies::Pending<'d>,
        native: server::Head<'_, '_, 'd, A::Plan, L, D, B, ID>,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        drop(input);
        // The input vacancy ends before this same root's response fields are written.
        let place = unsafe { ptr::addr_of_mut!((*self.slot).entry) };
        let target = unsafe { vacant(place.cast::<u8>()) };
        let owner = initial.install(reply, target);
        let mut cancellation_error = None;
        let prepared = if cancelled(
            native
                .h3
                .ingress()
                .cancelled(native.conn, id.stream_id(), native.life, native.handle),
            &mut cancellation_error,
        ) {
            encoder::Pending::discard(owner, native.h3.h3_mut(), id);
            Ok(ControlFlow::Continue(sark_core::life::Outcome::Cancelled))
        } else {
            Ok(ControlFlow::Break(owner))
        };
        // The pending owner and tag both belong to this original selected root.
        unsafe {
            self.live.send_reply(
                place.cast(),
                id,
                prepared,
                CLOSING,
                cancellation_error,
                native,
            );
        }
    }

    pub fn discard(self, input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>) {
        drop(input);
        self.live.remove();
    }

    pub fn stop(self, input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>) {
        drop(input);
        self.live.stop();
    }

    pub fn received(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        work: InputWork,
    ) -> InputWork {
        drop(input.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        if matches!(work, InputWork::PollRequired) {
            self.live.queue::<false, false>();
        }
        work
    }

    pub fn reserve(self, input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>) {
        drop(input);
        let mut entry = self.live;
        entry.idle();
        entry.entry.get_mut().entry = Entry::Reserved;
    }

    pub fn status<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
        code: sark_http::payload::response::status::Code,
        native: &mut server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> server::Outcome
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        drop(input);
        let mut selected = self.live;
        selected.entry.get_mut().entry = Entry::Responding(code);
        selected.queue::<false, false>();
        match D::transition(
            native.deadline,
            id,
            sark_core::deadline::timeline::Transition::ResponseReady,
            native.now,
        ) {
            Ok(()) => server::Outcome::Done,
            Err(error) => server::Outcome::Close(server::deadline::code(error)),
        }
    }

    pub fn head_response<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
        initial: encoder::Initial<M>,
        response: Result<
            crate::conn::io::replies::Pending<'d>,
            Result<crate::frame::ErrorCode, crate::conn::Error>,
        >,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> server::Outcome
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        match response {
            Ok(reply) => {
                self.send::<false, L, D, B>(input, initial, reply, native);
                server::Outcome::Done
            }
            Err(error) => {
                let id = self.id();
                self.reserve(input);
                server::Outcome::Reject(native.response_error(id, error))
            }
        }
    }

    pub fn guarded_response<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
        initial: encoder::Initial<M>,
        response: Result<
            crate::conn::io::replies::Pending<'d>,
            Result<crate::frame::ErrorCode, crate::conn::Error>,
        >,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> server::Outcome
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        let reply = match response {
            Ok(reply) => reply,
            Err(error) => {
                self.reserve(input);
                return server::Outcome::Reject(native.response_error(id, error));
            }
        };
        if let Err(code) = self.response_ready(native.deadline, native.now) {
            native.h3.h3_mut().reply().discard_initial(id.target());
            drop(reply);
            self.reserve(input);
            return server::Outcome::Close(code);
        }
        self.send::<true, L, D, B>(input, initial, reply, native);
        server::Outcome::Done
    }

    fn duplex<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
        session: A::Duplex,
        boundary: Boundary,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        segments: &o3::buffer::segments::raw::Header<
            o3::buffer::storage::NonEmpty<
                o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>,
            >,
        >,
    ) -> server::Outcome
    where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let buffer = match segments.try_hold() {
            Ok(buffer) => buffer,
            Err(error) => {
                drop(session);
                self.reserve(input);
                let error = requests::Error::Segments(o3::buffer::segments::Error::Retain(error));
                native.life.diagnostic(&error);
                return server::Outcome::Reject(server::request_error_code(error));
            }
        };
        let mut state = duplex::input::Input::open(session, duplex::input::Buf::new(buffer));
        let finished = match boundary {
            Boundary::More => Ok(()),
            Boundary::End => state.finish(),
        };
        drop(input);
        let mut selected = self.live;
        selected.entry.get_mut().entry = Entry::Duplex(duplex::State {
            input: state,
            response: duplex::Response::Pending,
        });
        selected.queue::<false, false>();
        match finished {
            Ok(()) => server::Outcome::Done,
            Err(error) => {
                let error = requests::Error::Duplex(error);
                native.life.diagnostic(&error);
                server::Outcome::Reject(server::request_error_code(error))
            }
        }
    }

    pub fn inactive<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        drop(input.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        native.close(crate::frame::ErrorCode::Internal);
    }

    pub fn step_failed<'scope, E: std::fmt::Debug, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        error: E,
        code: crate::frame::ErrorCode,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        let flow = sark_core::life::exchange::Id::new(native.handle, id.stream_id());
        let released = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        let mut selected = self.live;
        selected.idle();
        let code = match released {
            Ok(()) => {
                native.life.diagnostic(&error);
                drop(error);
                code
            }
            Err(release) => {
                native
                    .life
                    .diagnostic(&(error, body::Error::Credit(release)));
                crate::frame::ErrorCode::Internal
            }
        };
        if let Some(resident) = native.reject_input(id, code) {
            selected.entry.discard();
            native.rejected(id, resident, code);
        }
    }

    pub fn push_failed<'scope, E, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        error: E,
        code: crate::frame::ErrorCode,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        drop(error);
        let Some(resident) = native.reject_input(id, code) else {
            drop(input.into_uninit());
            unsafe {
                ptr::addr_of_mut!((*self.slot).entry)
                    .cast::<Entry>()
                    .write(Entry::Incoming(()))
            };
            return;
        };
        let flow = sark_core::life::exchange::Id::new(native.handle, id.stream_id());
        let result = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        self.live.remove();
        match result {
            Ok(()) => native.rejected(id, resident, code),
            Err(error) => native.close(server::request_error_code(error.into())),
        }
    }

    pub fn finish_failed<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        error: body::Error,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let id = self.id();
        let flow = sark_core::life::exchange::Id::new(native.handle, id.stream_id());
        let released = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        let mut selected = self.live;
        selected.idle();
        if let Err(release) = released {
            native.life.diagnostic(&error);
            native.life.diagnostic(&release);
            native.close(crate::frame::ErrorCode::Internal);
            return;
        }
        let code = server::body_error_code(&error);
        if let Some(resident) = native.reject_input(id, code) {
            selected.entry.discard();
            native.rejected(id, resident, code);
        }
    }

    pub fn response<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
        initial: encoder::Initial<M>,
        response: Result<
            crate::conn::io::replies::Pending<'d>,
            Result<crate::frame::ErrorCode, crate::conn::Error>,
        >,
        mut native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) where
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        match response {
            Ok(reply) => self.send::<false, L, D, B>(input, initial, reply, native),
            Err(error) => {
                let id = self.id();
                self.discard(input);
                let code = native.response_error(id, error);
                crate::manifold::owners::Projection::new(native.life, native.handle).reset(
                    native.conn,
                    id.target(),
                    code,
                );
                native.retired(id, false);
            }
        }
    }
}

pub(in crate::manifold) fn drive<'scope, 'd, A, O, L, E, B, const ID: u8>(
    state: &mut server::Session<'d, A, ID, L, E, O::Retention>,
    mut app: Pin<&mut A>,
    life: &mut O,
    conn: &mut dope_quic::conn::scope::Access<'scope, 'd, ID, B>,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: dope::core::driver::schedule::clock::Moment<'d>,
    parent: ready::Target<'d>,
) -> ControlFlow<(), Option<requests::Id>>
where
    A: server::Application<'d, ID>,
    O: sark_core::life::Mode<id::Handle<id::Driver<'d>, ID>, dope_quic::wire::stream::Id>
        + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: server::rotation::Policy<'d>,
    E: server::deadline::state::State<'d>,
    B: dope_quic::stream::Retain<'d>,
{
    use crate::{conn::io::replies, frame};
    use o3::buffer::hold;
    use sark_core::{life, manifold::task::response as task_response};
    use sark_http::payload::response::dispatch;
    use server::failure;

    let Some(mut live) = state.requests.entries.front::<false>() else {
        return ControlFlow::Continue(None);
    };
    let indexed = unsafe {
        o3::depot::raw::Proof::<
            _,
            o3::depot::index::Initialized<o3::depot::arena::hash::runtime::Indexed>,
        >::new((&live.entry, live.entry.slot_index()))
    };
    let slot = o3::depot::arena::hash::runtime::entry::Live::project_raw(indexed);
    let root = unsafe { ptr::addr_of_mut!((*slot).entry) };
    let id;
    let closing;
    let mut cancellation_error;
    let mut task;
    let flush = 'poll: {
        let outcome = 'send: {
            let initial = match unsafe { &mut *root } {
                Entry::Incoming(input) => {
                    let input = ptr::from_mut(input);
                    // SAFETY: this original row and account own the matched input.
                    return unsafe {
                        live.drive(
                            &mut state.requests.body_credit,
                            input,
                            app.as_mut(),
                            server::Head {
                                h3: &mut state.h3,
                                deadline: &mut state.deadline,
                                life,
                                conn,
                                handle,
                                now,
                            },
                            body::DEFAULT_BUILD_STEP_BUDGET,
                            parent,
                        )
                    };
                }
                Entry::Duplex(duplex) => {
                    let duplex = ptr::from_mut(duplex);
                    // SAFETY: the original occupied row owns this exact Duplex field.
                    let flush = unsafe {
                        live.poll_duplex(
                            duplex,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                        )
                    };
                    if flush {
                        state.flush_h3(life, conn, handle);
                    }
                    return ControlFlow::Break(());
                }
                Entry::Reserved | Entry::Stopped => {
                    crate::manifold::close_connection_scoped(
                        conn,
                        server::request_error_code(requests::Error::Dispatch),
                    );
                    return ControlFlow::Break(());
                }
                Entry::Initial(initial, owner) => {
                    id = requests::Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = false;
                    cancellation_error = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancellation_error,
                    ) {
                        let owner = unsafe { ptr::from_mut(owner).read() };
                        let initial = unsafe { take_slot(root, initial) };
                        A::cancel(app.as_mut(), owner);
                        encoder::Pending::discard(initial, state.h3.h3_mut(), id);
                        break 'poll finish_response(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(life::Outcome::Cancelled),
                            cancellation_error,
                        );
                    }
                    task = Some(unsafe { ptr::from_mut(owner).read() });
                    unsafe { take_slot(root, initial) }
                }
                Entry::Response(initial) => {
                    id = requests::Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = false;
                    cancellation_error = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancellation_error,
                    ) {
                        let initial = unsafe { take_slot(root, initial) };
                        encoder::Pending::discard(initial, state.h3.h3_mut(), id);
                        break 'poll finish_response(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(life::Outcome::Cancelled),
                            cancellation_error,
                        );
                    }
                    task = None;
                    unsafe { take_slot(root, initial) }
                }
                Entry::Closing(initial) => {
                    id = requests::Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = true;
                    cancellation_error = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancellation_error,
                    ) {
                        let initial = unsafe { take_slot(root, initial) };
                        encoder::Pending::discard(initial, state.h3.h3_mut(), id);
                        break 'poll finish_response(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(life::Outcome::Cancelled),
                            cancellation_error,
                        );
                    }
                    task = None;
                    unsafe { take_slot(root, initial) }
                }
                Entry::Responding(code) => {
                    id = requests::Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = true;
                    cancellation_error = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancellation_error,
                    ) {
                        unsafe { stop(root) };
                        break 'poll finish_response(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(life::Outcome::Cancelled),
                            cancellation_error,
                        );
                    }
                    task = None;
                    let code = *code;
                    unsafe { stop(root) };
                    let method = unsafe { ptr::addr_of!((*slot).method).read() };
                    match prepare_status(
                        unsafe { vacant(root.cast::<u8>()) },
                        state.h3.h3_mut(),
                        id,
                        method,
                        code,
                        life,
                        handle,
                    ) {
                        Ok(initial) => initial,
                        Err(code) => break 'send Err(code),
                    }
                }
                Entry::Chunk(value, owner) => {
                    id = requests::Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    let flow = life::exchange::Id::new(handle, id.stream_id());
                    closing = false;
                    cancellation_error = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancellation_error,
                    ) {
                        let owner = unsafe { ptr::from_mut(owner).read() };
                        let chunk = unsafe { take_slot(root, value) };
                        A::cancel(app.as_mut(), owner);
                        drop(chunk);
                        break 'poll finish_response(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(life::Outcome::Cancelled),
                            cancellation_error,
                        );
                    }
                    task = None;
                    let task = unsafe { ptr::from_mut(owner).read() };
                    let owner = unsafe { take_slot(root, value) };
                    let sent = if O::STREAM_CHARGE {
                        state
                            .h3
                            .h3_mut()
                            .reply()
                            .send_chunk::<hold::evidence::On>(id.target(), owner)
                            .map(Some)
                    } else {
                        state
                            .h3
                            .h3_mut()
                            .reply()
                            .send_chunk::<hold::evidence::Off>(id.target(), owner)
                            .map(|_| None)
                    };
                    let charge = match sent {
                        Ok(charge) => charge,
                        Err((error, owner)) if state.h3.h3().queues.is_pressure(&error) => {
                            drop(owner.into_uninit());
                            unsafe {
                                ptr::addr_of_mut!(
                                    (*root.cast::<Payload<
                                        replies::Plan<dispatch::chunk::Chunk<'d>>,
                                        A::Task,
                                    >>())
                                    .other
                                )
                                .write(task);
                                root.cast::<Entry>().write(Entry::Chunk((), ()));
                            }
                            live.queue::<true, false>();
                            break 'poll !conn.view().is_closing();
                        }
                        Err((error, owner)) => {
                            let code = failure::response(life, handle, id, error);
                            drop(owner);
                            A::cancel(app.as_mut(), task);
                            break 'send Err(code);
                        }
                    };
                    if let Some(charge) = charge {
                        use sark_http::owner::{self, cause};
                        life::owners::Projection::new(life).apply(owner::Effect::new(
                            flow,
                            charge,
                            owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                        ));
                    }
                    if A::resume(app.as_mut(), &task) {
                        unsafe { root.write(Entry::Streaming(task)) };
                        live.idle();
                        break 'poll !conn.view().is_closing();
                    }
                    A::cancel(app.as_mut(), task);
                    break 'send Err(frame::ErrorCode::Internal);
                }
                Entry::Finishing => {
                    id = requests::Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    let flow = life::exchange::Id::new(handle, id.stream_id());
                    closing = false;
                    cancellation_error = None;
                    if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancellation_error,
                    ) {
                        unsafe { stop(root) };
                        break 'poll finish_response(
                            live,
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            conn,
                            handle,
                            now,
                            id,
                            closing,
                            Ok(life::Outcome::Cancelled),
                            cancellation_error,
                        );
                    }
                    task = None;
                    unsafe { stop(root) };
                    match state.h3.h3_mut().reply().finish(id.target()) {
                        Ok(charge) => {
                            use sark_http::owner::{self, cause};
                            life::owners::Projection::new(life).apply(owner::Effect::new(
                                flow,
                                charge,
                                owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                            ));
                            break 'send Ok(life::Outcome::Completed);
                        }
                        Err(error) if state.h3.h3().queues.is_pressure(&error) => {
                            unsafe { root.write(Entry::Finishing) };
                            live.queue::<true, false>();
                            break 'poll !conn.view().is_closing();
                        }
                        Err(error) => break 'send Err(failure::response(life, handle, id, error)),
                    }
                }
                Entry::Active(owner) => {
                    id = requests::Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    let flow = life::exchange::Id::new(handle, id.stream_id());
                    closing = false;
                    cancellation_error = None;
                    let outcome = if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancellation_error,
                    ) {
                        Ok(life::Outcome::Cancelled)
                    } else {
                        Err(crate::frame::ErrorCode::Internal)
                    };
                    let owner = unsafe { ptr::from_mut(owner).read() };
                    unsafe { stop(root) };
                    A::cancel(app.as_mut(), owner);
                    life.observe(life::Event::TaskCancelled(flow));
                    break 'poll finish_response(
                        live,
                        &mut state.h3,
                        &mut state.deadline,
                        life,
                        conn,
                        handle,
                        now,
                        id,
                        closing,
                        outcome,
                        cancellation_error,
                    );
                }
                Entry::Streaming(owner) => {
                    id = requests::Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = false;
                    cancellation_error = None;
                    let outcome = if cancelled(
                        state
                            .h3
                            .ingress()
                            .cancelled(conn, id.stream_id(), life, handle),
                        &mut cancellation_error,
                    ) {
                        Ok(life::Outcome::Cancelled)
                    } else {
                        Err(crate::frame::ErrorCode::Internal)
                    };
                    let owner = unsafe { ptr::from_mut(owner).read() };
                    unsafe { stop(root) };
                    A::cancel(app.as_mut(), owner);
                    break 'poll finish_response(
                        live,
                        &mut state.h3,
                        &mut state.deadline,
                        life,
                        conn,
                        handle,
                        now,
                        id,
                        closing,
                        outcome,
                        cancellation_error,
                    );
                }
            };
            match send(
                initial,
                &mut state.h3,
                &mut state.deadline,
                life,
                handle,
                now,
                id,
            ) {
                Ok(ControlFlow::Break(owner)) => {
                    drop(owner.into_uninit());
                    unsafe {
                        if let Some(task) = task {
                            ptr::addr_of_mut!(
                                (*root
                                    .cast::<Payload<encoder::Pending<'d, O::Retention>, A::Task>>(
                                    ))
                                .other
                            )
                            .write(task);
                            root.cast::<Entry>().write(Entry::Initial((), ()));
                        } else {
                            root.cast::<Entry>().write(if closing {
                                Entry::Closing(())
                            } else {
                                Entry::Response(())
                            });
                        }
                    }
                    live.queue::<true, false>();
                    break 'poll !conn.view().is_closing();
                }
                Ok(ControlFlow::Continue(task_response::State::Complete(outcome))) => Ok(outcome),
                Ok(ControlFlow::Continue(task_response::State::Streaming)) => {
                    if let Some(owner) = task.take() {
                        if A::resume(app.as_mut(), &owner) {
                            unsafe { root.write(Entry::Streaming(owner)) };
                            live.idle();
                            break 'poll !conn.view().is_closing();
                        }
                        task = Some(owner);
                    }
                    Err(frame::ErrorCode::Internal)
                }
                Err(code) => Err(code),
            }
        };
        if let Some(task) = task {
            A::cancel(app, task);
        }
        finish_response(
            live,
            &mut state.h3,
            &mut state.deadline,
            life,
            conn,
            handle,
            now,
            id,
            closing,
            outcome,
            cancellation_error,
        )
    };
    if flush {
        state.flush_h3(life, conn, handle);
    }
    ControlFlow::Break(())
}

// The selected repr(u8) tag is disjoint from its initialized payload.
pub(in crate::manifold) unsafe fn stop<I, C, D, T, R, B>(entry: *mut Entry<I, C, D, T, R, B>) {
    unsafe { entry.cast::<Entry>().write(Entry::Stopped) };
}

pub(in crate::manifold::requests) unsafe fn take_slot<'a, I, C, D, T, R, B, V>(
    entry: *mut Entry<I, C, D, T, R, B>,
    value: &'a mut V,
) -> slot::Occupied<'a, V> {
    let value = ptr::from_mut(value).cast::<MaybeUninit<V>>();
    unsafe {
        stop(entry);
        slot::raw::Vacant::new(&mut *value).assume_init()
    }
}

// SAFETY: the caller owns the resident map loan. The field is the sole payload
// of the matched variant and neither pointer has been invalidated since selection.
unsafe fn withdraw<I, C, D, T, R, B, V>(entry: *mut Entry<I, C, D, T, R, B>, field: *mut V) -> V {
    let owned = unsafe { field.read() };
    unsafe { entry.write(Entry::Stopped) };
    owned
}

pub(in crate::manifold) fn stop_stream<'scope, 'd, B: dope_quic::stream::Recv, const ID: u8>(
    conn: &mut dope_quic::conn::scope::Access<'scope, 'd, ID, B>,
    resident: dope_quic::conn::stream::resident::Handle<'scope>,
    stream: dope_quic::wire::stream::Id,
) {
    use dope_quic::wire::stream::Direction;
    if !matches!(stream.direction(), Direction::Bidi) {
        return;
    }
    let code = crate::frame::ErrorCode::RequestCancelled;
    let app = dope_quic::errors::Code::from_u16(code.wire_code());
    if let Err(error) = conn.try_stop(resident, app) {
        let error: crate::manifold::Error = error.into();
        crate::manifold::close_connection_scoped(conn, error.code());
    }
}

impl<'d, A: server::Application<'d, ID>, M: dope_quic::stream::release::Mode, const ID: u8>
    requests::book::Book<'d, A, M, ID>
{
    pub(in crate::manifold) fn retire<O>(
        &mut self,
        id: requests::Id,
        h3: &mut crate::manifold::Session<'d, A::Plan, sark_http::field::metadata::block::Plan>,
        mut app: Pin<&mut A>,
        life: &mut O,
        flow: sark_core::life::exchange::Id<
            id::Handle<id::Driver<'d>, ID>,
            dope_quic::wire::stream::Id,
        >,
    ) -> Result<exchange::Reset, requests::Error>
    where
        O: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            >,
    {
        let mut selected = self.entries.entry(id)?;
        let live = unsafe {
            o3::depot::raw::Proof::<
                _,
                o3::depot::index::Initialized<o3::depot::arena::hash::runtime::Indexed>,
            >::new((&selected.entry, selected.entry.slot_index()))
        };
        let slot = o3::depot::arena::hash::runtime::entry::Live::project_raw(live);
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        match unsafe { &mut *place } {
            Entry::Active(task) => {
                selected.idle();
                let task = unsafe { ptr::from_mut(task).read() };
                unsafe { stop(place) };
                A::cancel(app.as_mut(), task);
                life.observe(sark_core::life::Event::TaskCancelled(flow));
            }
            Entry::Streaming(task) => {
                selected.idle();
                let task = unsafe { ptr::from_mut(task).read() };
                unsafe { stop(place) };
                A::cancel(app.as_mut(), task);
            }
            Entry::Initial(initial, task) => {
                selected.idle();
                let task = unsafe { ptr::from_mut(task).read() };
                let initial = unsafe { take_slot(place, initial) };
                A::cancel(app.as_mut(), task);
                encoder::Pending::discard(initial, h3.h3_mut(), id);
            }
            Entry::Chunk(chunk, task) => {
                selected.idle();
                let task = unsafe { ptr::from_mut(task).read() };
                let chunk = unsafe { take_slot(place, chunk) };
                A::cancel(app.as_mut(), task);
                drop(chunk);
            }
            Entry::Response(initial) | Entry::Closing(initial) => {
                selected.idle();
                let initial = unsafe { take_slot(place, initial) };
                encoder::Pending::discard(initial, h3.h3_mut(), id);
            }
            Entry::Finishing => {
                selected.idle();
                unsafe { stop(place) };
            }
            Entry::Incoming(input) => {
                let proof = life.body(flow);
                return self.body_credit.scope(|mut ledger| {
                    // This account and matched input are retained by the original Book.
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { stop(place) };
                    let loan = unsafe { loan.into_slot() };
                    match <A::Incoming>::release(loan) {
                        Some(release) => {
                            let result = release.try_abandon(&mut ledger, proof);
                            selected.remove();
                            result
                                .map(|()| exchange::Reset::Cancelled)
                                .map_err(requests::Error::from)
                        }
                        None => {
                            selected.remove();
                            drop(proof);
                            Ok(exchange::Reset::Cancelled)
                        }
                    }
                });
            }
            entry @ (Entry::Reserved | Entry::Responding(_) | Entry::Duplex(_)) => {
                let proof = life.body(flow);
                *entry = Entry::Stopped;
                selected.remove();
                drop(proof);
                return Ok(exchange::Reset::Cancelled);
            }
            Entry::Stopped => {
                let proof = life.body(flow);
                selected.remove();
                drop(proof);
                return Ok(exchange::Reset::Missing);
            }
        }
        selected.entry.discard();
        Ok(exchange::Reset::Cancelled)
    }

    pub(in crate::manifold) fn stop<'scope, O, B, const SEND_STOP: bool>(
        &mut self,
        id: requests::Id,
        h3: &mut crate::manifold::Session<'d, A::Plan, sark_http::field::metadata::block::Plan>,
        mut app: Pin<&mut A>,
        life: &mut O,
        conn: &mut dope_quic::conn::scope::Access<'scope, 'd, ID, B>,
        resident: dope_quic::conn::stream::resident::Handle<'scope>,
        flow: sark_core::life::exchange::Id<
            id::Handle<id::Driver<'d>, ID>,
            dope_quic::wire::stream::Id,
        >,
    ) -> Result<exchange::Stop, requests::Error>
    where
        O: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            >,
        B: dope_quic::stream::Recv,
    {
        self.body_credit.scope(|mut ledger| {
            let proof = life.body(flow);
            let mut selected = self.entries.entry(id)?;
            let live = unsafe {
                o3::depot::raw::Proof::<
                    _,
                    o3::depot::index::Initialized<o3::depot::arena::hash::runtime::Indexed>,
                >::new((&selected.entry, selected.entry.slot_index()))
            };
            let slot = o3::depot::arena::hash::runtime::entry::Live::project_raw(live);
            let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
            let finished;
            match unsafe { &mut *place } {
                Entry::Active(task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                    life.observe(sark_core::life::Event::TaskCancelled(flow));
                }
                Entry::Streaming(task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                }
                Entry::Initial(initial, task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    let initial = unsafe { take_slot(place, initial) };
                    A::cancel(app.as_mut(), task);
                    encoder::Pending::discard(initial, h3.h3_mut(), id);
                }
                Entry::Chunk(chunk, task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    let chunk = unsafe { take_slot(place, chunk) };
                    A::cancel(app.as_mut(), task);
                    drop(chunk);
                }
                Entry::Response(initial) | Entry::Closing(initial) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let initial = unsafe { take_slot(place, initial) };
                    encoder::Pending::discard(initial, h3.h3_mut(), id);
                }
                Entry::Finishing => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    unsafe { stop(place) };
                }
                Entry::Stopped => {
                    drop(selected);
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(exchange::Stop::Ignored);
                }
                entry @ (Entry::Reserved | Entry::Responding(_)) => {
                    *entry = Entry::Stopped;
                    selected.stop();
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(exchange::Stop::Exchange(0));
                }
                Entry::Duplex(state) => {
                    let state = unsafe { withdraw(place, state) };
                    let bytes = state.input.into_buffer().discard();
                    selected.stop();
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(exchange::Stop::Exchange(bytes));
                }
                Entry::Incoming(input) => {
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { stop(place) };
                    let loan = unsafe { loan.into_slot() };
                    match <A::Incoming>::release(loan) {
                        Some(release) => {
                            let result = release.try_abandon(&mut ledger, proof);
                            selected.stop();
                            result.map_err(requests::Error::from)?;
                        }
                        None => {
                            selected.stop();
                            drop(proof);
                        }
                    }
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(exchange::Stop::Exchange(0));
                }
            }
            if finished {
                selected.entry.discard();
            }
            Ok(exchange::Stop::Task)
        })
    }
}

/// A selected request slot retaining its exact issuing account identity.
pub(in crate::manifold) struct Credit<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    O: credit::Origin,
    const ID: u8,
> {
    live: Occupied<'a, 'd, A, M, ID>,
    invariant: PhantomData<fn(O) -> O>,
}

// SAFETY: rebinding retains the same exclusive request slot, queue roots and
// owners; the carrier supplies the exact account origin retained by Credit.
unsafe impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> credit::raw::Bind for Occupied<'a, 'd, A, M, ID>
{
    type Origin = credit::raw::Stored;
    type Bound<O: credit::Origin> = Credit<'a, 'd, A, M, O, ID>;

    unsafe fn bind<O: credit::Origin>(self, _: O) -> Self::Bound<O> {
        Credit {
            live: self,
            invariant: PhantomData,
        }
    }
}

pub(in crate::manifold::requests::entries) fn send<'pending, 'd, P, M, O, E, const ID: u8>(
    owner: slot::Occupied<'pending, encoder::Pending<'d, M>>,
    h3: &mut manifold::Session<'d, P, block::Plan>,
    deadline: &mut E,
    life: &mut O,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: clock::Moment<'d>,
    id: requests::Id,
) -> Result<
    ControlFlow<slot::Occupied<'pending, encoder::Pending<'d, M>>, response::State>,
    frame::ErrorCode,
>
where
    P: rules::Policy,
    M: release::Mode,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    E: State<'d>,
{
    use sark_core::life::exchange;

    let flow = exchange::Id::new(handle, id.stream_id());
    let sent = encoder::Pending::send(owner, h3.h3_mut(), id, life, flow)
        .map_err(|error| failure::response(life, handle, id, error))?;
    if matches!(&sent, ControlFlow::Continue(response::State::Streaming)) {
        E::transition(deadline, id, timeline::Transition::ResponseCommitted, now)
            .map_err(deadline::code)?;
    }
    Ok(sent)
}

pub(in crate::manifold::requests::entries) fn cancelled(
    result: Result<bool, manifold::Error>,
    failure: &mut Option<manifold::Error>,
) -> bool {
    match result {
        Ok(value) => value,
        Err(error) => {
            *failure = Some(error);
            true
        }
    }
}

pub(in crate::manifold::requests::entries) fn prepare_status<'s, 'd, M, P, O, const ID: u8>(
    mut owner: slot::raw::Vacant<'s, encoder::Pending<'d, M>>,
    conn: &mut conn::Connection<
        'd,
        P,
        rules::RejectPush,
        block::Plan,
    >,
    id: requests::Id,
    method: Method,
    code: Code,
    life: &mut O,
    handle: id::Handle<id::Driver<'d>, ID>,
) -> Result<slot::Occupied<'s, encoder::Pending<'d, M>>, frame::ErrorCode>
where
    M: release::Mode,
    P: rules::Policy,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
{
    let metadata = encoder::raw::begin(
        &mut owner,
        response::State::Complete(life::Outcome::Rejected),
    );
    let writer = encoder::Encoder::deferred::<O, id::Handle<id::Driver<'d>, ID>>(
        conn,
        id.target(),
        method,
        metadata,
    );
    match writer.status(code) {
        Ok(output) => Ok(unsafe { encoder::raw::commit(owner, output) }),
        Err(error) => Err(failure::response(life, handle, id, error)),
    }
}

pub(in crate::manifold::requests::entries) fn finish_response<'d, A, M, O, E, B, const ID: u8>(
    mut slot: entries::Occupied<'_, 'd, A, M, ID>,
    h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
    deadline: &mut E,
    life: &mut O,
    conn: &mut scope::Access<'_, 'd, ID, B>,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: clock::Moment<'d>,
    id: requests::Id,
    closing: bool,
    outcome: Result<life::Outcome, frame::ErrorCode>,
    cancel: Option<manifold::Error>,
) -> bool
where
    A: server::Application<'d, ID>,
    M: release::Mode,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    E: State<'d>,
    B: stream::Recv,
{
    use sark_core::life::exchange;

    let finished = slot.entry.get().finished;
    let removed = if closing || finished {
        slot.remove();
        Some(finished)
    } else {
        slot.idle();
        None
    };
    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(code) => {
            if let Err(error) = session::discard_response(h3, life, handle, id.stream_id()) {
                manifold::close_connection_scoped(conn, error.error_code());
            }
            Projection::new(life, handle).reset(conn, id.target(), code);
            life::Outcome::Rejected
        }
    };
    let retired = match removed {
        Some(finished) => finish::removed(h3, deadline, now, conn, id, !finished),
        None => finish::retained(deadline, id, now),
    };
    exchange::Id::new(handle, id.stream_id()).retire(life, outcome);
    if let Err(error) = retired {
        manifold::close_connection_scoped(conn, error.code());
    }
    if let Some(error) = cancel {
        if let Err(discard) = session::discard_response(h3, life, handle, id.stream_id()) {
            manifold::close_connection_scoped(conn, discard.error_code());
        }
        manifold::close_connection_scoped(conn, error.code());
        return false;
    }
    !conn.view().is_closing()
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    O: credit::Origin,
    const ID: u8,
> Credit<'a, 'd, A, M, O, ID>
{
    pub(in crate::manifold::requests) fn reset<E: credit::Evidence>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        proof: E,
    ) -> Result<exchange::Reset, requests::Error> {
        use exchange::Reset;
        let mut selected = self.live;
        let place = ptr::from_mut(&mut selected.entry.get_mut().entry);
        let result = match unsafe { &mut *place } {
            Entry::Incoming(input) => {
                let loan = unsafe { ledger.bind_mut(input) };
                unsafe { stop(place) };
                let loan = unsafe { loan.into_slot() };
                let released = match <A::Incoming>::release(loan) {
                    Some(release) => release.try_abandon(ledger, proof),
                    None => Ok(()),
                };
                released
                    .map(|()| Reset::Cancelled)
                    .map_err(requests::Error::from)
            }
            entry @ (Entry::Reserved | Entry::Responding(_) | Entry::Duplex(_)) => {
                *entry = Entry::Stopped;
                Ok(Reset::Cancelled)
            }
            Entry::Stopped => Ok(Reset::Missing),
            Entry::Active(_)
            | Entry::Streaming(_)
            | Entry::Initial(..)
            | Entry::Chunk(..)
            | Entry::Finishing
            | Entry::Response(_)
            | Entry::Closing(_) => return Ok(Reset::Missing),
        };
        selected.remove();
        result
    }

    pub(in crate::manifold::requests) fn try_finish<'scope, L, D, B>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        app: &A,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
    ) -> Result<exchange::Termination, requests::Error>
    where
        A: 'a,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        use exchange::Termination;
        let mut selected = self.live;
        let slot = ptr::from_mut(selected.entry.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        match unsafe { &mut *place } {
            Entry::Reserved => {
                selected.remove();
                Ok(Termination::Cancelled)
            }
            Entry::Stopped => {
                selected.remove();
                Ok(Termination::Removed)
            }
            Entry::Active(_)
            | Entry::Streaming(_)
            | Entry::Initial(..)
            | Entry::Chunk(..)
            | Entry::Finishing
            | Entry::Response(_)
            | Entry::Closing(_) => Ok(Termination::Retained),
            Entry::Responding(_) => Ok(Termination::InputFinished),
            Entry::Incoming(input) => {
                // This issuing account and selected root grant one exclusive input loan.
                let input = unsafe { ledger.bind_mut(input) };
                unsafe { stop(place) };
                let input = unsafe { input.into_slot() };
                let root = Input {
                    live: selected,
                    slot,
                    origin: PhantomData,
                };
                A::finish_incoming(app, root, input, ledger, native);
                Ok(Termination::InputFinished)
            }
            Entry::Duplex(state) => {
                state.input.finish().map_err(requests::Error::from)?;
                selected.wake_if_idle();
                Ok(Termination::InputFinished)
            }
        }
    }
}

impl<
    'a,
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    O: credit::Origin,
    const ID: u8,
> Credit<'a, 'd, A, M, O, ID>
{
    pub(in crate::manifold::requests) fn push<'scope, L, D, B>(
        self,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: server::Head<'_, 'scope, 'd, A::Plan, L, D, B, ID>,
        input: Option<segments::raw::Data<'d, (), Infallible>>,
        boundary: Boundary,
        request: credit::Limits,
        connection: credit::Limits,
    ) -> Push
    where
        A: 'a,
        L: sark_core::life::Mode<
                id::Handle<id::Driver<'d>, ID>,
                dope_quic::wire::stream::Id,
                Retention = M,
            > + server::failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: server::deadline::state::State<'d>,
        B: dope_quic::stream::Recv,
    {
        let mut selected = self.live;
        let slot = ptr::from_mut(selected.entry.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        match unsafe { &mut *place } {
            Entry::Incoming(receiver) => {
                let receiver = unsafe { ledger.bind_mut(receiver) };
                unsafe { stop(place) };
                let receiver = unsafe { receiver.into_slot() };
                let root = Input {
                    live: selected,
                    slot,
                    origin: PhantomData,
                };
                match A::push_incoming(
                    root, receiver, ledger, native, input, boundary, request, connection,
                ) {
                    Some(InputWork::NeedInput) => Push::Consumed,
                    Some(InputWork::PollRequired) => Push::Building,
                    None => Push::Handled,
                }
            }
            Entry::Duplex(state) => match state.input.push(input, boundary) {
                Ok(()) => {
                    selected.wake_if_idle();
                    Push::Queued
                }
                Err(rejected) => {
                    let (input, error) = match rejected {
                        PushError::Finished(input) => {
                            (input, Error::Body(body::Error::InputFinished))
                        }
                        PushError::Buffer(rejected) => rejected.into_parts(),
                        PushError::Finish { input, error } => (input, Error::Duplex(error)),
                    };
                    drop(input);
                    Push::Failed(error)
                }
            },
            Entry::Responding(_) | Entry::Response(_) | Entry::Closing(_) => Push::Consumed,
            entry => Push::Inactive {
                phase: entry.phase(),
            },
        }
    }
}
