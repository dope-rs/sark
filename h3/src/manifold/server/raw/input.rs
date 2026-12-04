use crate::{
    frame::ErrorCode,
    manifold::{
        requests::{self, Error},
        server::{
            self,
            deadline::state,
            failure,
            task::ingress::head::{self, InputWork},
        },
    },
};
use dope_quic::{
    conn::id,
    stream::{Recv, Retain, release},
    wire::stream,
};
use o3::{buffer::segments, mem::slot};
use sark_core::{
    body::{
        self,
        admit::{self, Start},
        credit, flow,
    },
    decode::incoming::{self, Incoming as _},
    life::{self, Event},
    manifold::{Invoke, Route, stream::Boundary},
    request,
    route::Schema,
};
use sark_http::{field::metadata::section::storage::Bytes, payload::response::Method};
use std::{
    convert::Infallible,
    fmt::Debug,
    marker::PhantomData,
    mem::MaybeUninit,
    ops::ControlFlow,
    ptr::{self, NonNull},
};

pub struct Input<
    'a,
    'd,
    A: server::raw::Application<'d, ID>,
    M: release::Mode,
    O: credit::Origin,
    const ID: u8,
> {
    pub(super) live: server::raw::Occupied<'a, 'd, A, M, ID>,
    pub(super) slot: *mut server::raw::Slot<'d, A, M, ID>,
    pub(super) origin: PhantomData<fn(O) -> O>,
}

impl<'a, 'd, A: server::raw::Application<'d, ID>, M: release::Mode, O: credit::Origin, const ID: u8>
    Input<'a, 'd, A, M, O, ID>
{
    pub fn id(&self) -> requests::Id {
        use requests::Id;
        let identity = unsafe { ptr::addr_of!((*self.slot).identity).read() };
        Id::from_entry(identity, self.live.entry.key())
    }

    pub fn method(&self) -> Method {
        unsafe { ptr::addr_of!((*self.slot).method).read() }
    }

    pub fn wait<const ROTATE: bool>(
        mut self,
        input: credit::raw::Loan<slot::Occupied<'_, A::Incoming>, O>,
        work: InputWork,
    ) -> Option<requests::Id> {
        use crate::manifold::server::raw::Entry;
        let id = self.id();
        drop(input.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        match work {
            InputWork::NeedInput => {
                if ROTATE {
                    self.live.idle();
                }
                Some(id)
            }
            InputWork::PollRequired => {
                self.live.queue::<false, ROTATE>();
                None
            }
        }
    }

    pub fn vacant(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
    ) -> server::raw::Occupied<'a, 'd, A, M, ID> {
        drop(input);
        self.live
    }

    /// # Safety
    /// Both tags name the admitted full products in this incoming root.
    pub unsafe fn open_buffer<'scope, const STREAM: bool, R, S, Q, T: Copy, L, D, B>(
        self,
        mut input: credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
        start: Start,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        [open, ready]: [T; 2],
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let pointer = input.as_mut_ptr().cast::<A::Incoming>();
        match unsafe {
            incoming::raw::Buffered::<
                T,
                <Q::Head as request::Projection<Q>>::Data<Bytes>,
                flow::raw::Receiver<'d, Q::Body, (), Infallible>,
            >::start(input, start)
        } {
            ControlFlow::Continue(body) => {
                let place = pointer
                    .cast::<incoming::raw::Buffered<
                        T,
                        <Q::Head as request::Projection<Q>>::Data<Bytes>,
                        flow::raw::Receiver<'d, Q::Body, (), Infallible>,
                    >>()
                    .as_ptr();
                // SAFETY: the body is initialized and these fields are disjoint in the admitted root.
                unsafe {
                    ptr::addr_of_mut!((*place).head).write(head);
                    ptr::addr_of_mut!((*place).tag).write(open);
                }
                let input = unsafe { body.project(pointer) };
                let _ = self.wait::<true>(input, InputWork::NeedInput);
            }
            ControlFlow::Break(body) => {
                if STREAM {
                    let place = pointer
                        .cast::<incoming::raw::Buffered<
                            T,
                            <Q::Head as request::Projection<Q>>::Data<Bytes>,
                            flow::raw::Receiver<'d, Q::Body, (), Infallible, admit::Buffered>,
                        >>()
                        .as_ptr();
                    // SAFETY: the complete Buffered layout was admitted before initialization.
                    unsafe {
                        ptr::addr_of_mut!((*place).head).write(head);
                        ptr::addr_of_mut!((*place).tag).write(ready);
                    }
                    let input = unsafe { body.project(pointer) };
                    let _ = self.wait::<true>(input, InputWork::PollRequired);
                } else {
                    unsafe {
                        self.respond::<true, R, S, Q, L, D, B>(body, head, app, ledger, native)
                    }
                }
            }
        }
    }

    /// # Safety
    /// Body and tag select this route's complete admitted buffered product.
    pub unsafe fn push_buffer<'scope, const STREAM: bool, R, S, Q, T: Copy, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        body: NonNull<flow::raw::Receiver<'d, Q::Body, (), Infallible>>,
        ready: T,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), Infallible>>,
        bytes: usize,
        boundary: Boundary,
        request: credit::Limits,
        total: credit::Limits,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Retain<'d>,
    {
        use flow::PushError;
        use life::exchange::Id;
        let id = self.id();
        let result = {
            let mut event = native.life.body(Id::new(native.handle, id.stream_id()));
            let root = native.h3.h3.ingress.segments.get();
            unsafe {
                flow::raw::Receiver::join(
                    &mut input.reborrow().project(body),
                    ledger,
                    &mut event,
                    source,
                    root,
                    request,
                    total,
                )
            }
        };
        match result {
            Ok(()) => {}
            Err(PushError::Body(error)) => {
                let code = ErrorCode::from(&error);
                return self.push_error(input, ledger, native, error, code);
            }
            Err(PushError::Codec(error)) => {
                let code = ErrorCode::from(<Q::Body as flow::raw::Buffer<'d>>::reject_join(
                    error.error(),
                ));
                return self.push_error(input, ledger, native, error, code);
            }
        }
        if let Err(error) = native
            .h3
            .ingress()
            .consumed(native.conn, id.stream_id(), bytes)
        {
            let _ = self.wait::<false>(input, InputWork::NeedInput);
            return native.close(error.code());
        }
        if let Err(code) = native.progress(id, bytes, boundary) {
            let _ = self.wait::<false>(input, InputWork::NeedInput);
            return native.close(code);
        }
        if boundary == Boundary::More {
            let _ = self.wait::<false>(input, InputWork::NeedInput);
            return;
        }
        native
            .life
            .observe(Event::InputFinished(Id::new(native.handle, id.stream_id())));
        unsafe {
            self.finish_body::<STREAM, R, S, Q, T, L, D, B>(input, ready, app, ledger, native);
        }
    }

    /// # Safety
    /// The initialized incoming product has this route's admitted buffered layout.
    pub unsafe fn finish_body<'scope, const STREAM: bool, R, S, Q, T: Copy, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ready: T,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let mut input = input.into_uninit();
        if let Err(error) = unsafe {
            incoming::raw::Buffered::<
                T,
                <Q::Head as request::Projection<Q>>::Data<Bytes>,
                flow::raw::Receiver<'d, Q::Body, (), Infallible>,
            >::buffer(&mut input)
        } {
            return self.end_error(unsafe { input.assume_init() }, ledger, native, error);
        }
        let pointer = input.as_mut_ptr().cast::<incoming::raw::Buffered<
            T,
            <Q::Head as request::Projection<Q>>::Data<Bytes>,
            flow::raw::Receiver<'d, Q::Body, (), Infallible, admit::Buffered>,
        >>();
        if STREAM {
            unsafe { ptr::addr_of_mut!((*pointer.as_ptr()).tag).write(ready) };
            let input = unsafe { input.assume_init() };
            let _ = self.wait::<true>(input, InputWork::PollRequired);
        } else {
            let input = unsafe { input.project(pointer) };
            let (head, body) = incoming::raw::Buffered::take(input);
            unsafe {
                self.respond::<false, R, S, Q, L, D, B>(body, head, app, ledger, native);
            }
        }
    }

    pub fn step_error<'scope, E: Debug, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        error: E,
        code: ErrorCode,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use body::Error;
        use life::exchange::Id;
        let id = self.id();
        let flow = Id::new(native.handle, id.stream_id());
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
                native.life.diagnostic(&(error, Error::Credit(release)));
                ErrorCode::Internal
            }
        };
        if let Some(resident) = native.reject_input(id, code) {
            selected.entry.discard();
            native.rejected(id, resident, code);
        }
    }

    pub fn push_error<'scope, E, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        error: E,
        code: ErrorCode,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use crate::manifold::server::raw::Entry;
        use life::exchange::Id;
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
        let flow = Id::new(native.handle, id.stream_id());
        let result = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        self.live.remove();
        match result {
            Ok(()) => native.rejected(id, resident, code),
            Err(error) => native.close(Error::from(error).code()),
        }
    }

    pub fn end_error<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        error: body::Error,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        let id = self.id();
        let flow = Id::new(native.handle, id.stream_id());
        let released = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        let mut selected = self.live;
        selected.idle();
        if let Err(release) = released {
            native.life.diagnostic(&error);
            native.life.diagnostic(&release);
            native.close(ErrorCode::Internal);
            return;
        }
        let code = ErrorCode::from(&error);
        if let Some(resident) = native.reject_input(id, code) {
            selected.entry.discard();
            native.rejected(id, resident, code);
        }
    }
    /// # Safety
    /// Body is the initialized buffered field of this root, and head belongs to the same request.
    pub unsafe fn respond<'scope, const INITIAL: bool, R, S, Q, L, D, B>(
        self,
        body: credit::raw::Loan<
            slot::Occupied<'_, flow::raw::Receiver<'d, Q::Body, (), Infallible, admit::Buffered>>,
            O,
        >,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use crate::manifold::owners::Projection;
        let body = {
            let mut evidence = native.evidence(&self);
            body.admit(ledger, &mut evidence)
        };
        let mut output = MaybeUninit::uninit();
        let id = self.id();
        let response = native.dispatch::<R, S, Q, ()>(
            id,
            self.method(),
            body,
            head,
            app,
            (),
            slot::raw::Vacant::new(&mut output),
        );
        let entry = unsafe { ptr::addr_of_mut!((*self.slot).entry) };
        let mut selected = self.live;
        match response {
            Ok((reply, _)) => {
                let _ = unsafe {
                    selected.publish::<false, _, _, _>(entry.cast(), id, reply, false, native)
                };
            }
            Err(error) if INITIAL => {
                selected.reserve();
                let code = native.error(id, error);
                selected.reject_input(code, native);
            }
            Err(error) => {
                selected.remove();
                let code = native.error(id, error);
                Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
                native.retired(id, false);
            }
        }
    }
}
