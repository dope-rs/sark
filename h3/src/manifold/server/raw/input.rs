use crate::{
    frame::ErrorCode,
    manifold::{
        requests::{self, Error},
        server::{
            self,
            lane::Plan,
            task::ingress::head::{self, InputWork},
        },
    },
};
use o3::mem::slot;
use sark_core::{
    body::{self, admit, credit, flow},
    decode,
    life::{self, Mode as _},
    manifold::{Invoke, Route},
    request,
    route::Schema,
};
use sark_http::{field::metadata::section::storage::Bytes, payload::response::Method};
use std::{
    convert::Infallible, fmt::Debug, marker::PhantomData, mem::MaybeUninit, ops::ControlFlow, ptr,
};

pub struct Input<
    'a,
    'd,
    X: Plan<'d, ID>,
    O: credit::Origin,
    const ID: u8,
    const VACANT: bool = false,
> {
    pub(super) live: server::raw::Occupied<'a, 'd, X::App, X::Retention, ID>,
    pub(super) slot: *mut server::raw::Slot<'d, X::App, X::Retention, ID>,
    pub(super) origin: PhantomData<fn(O) -> O>,
}

impl<'d, X: Plan<'d, ID>, O: credit::Origin, const ID: u8, const VACANT: bool>
    Input<'_, 'd, X, O, ID, VACANT>
{
    pub fn id(&self) -> requests::Id {
        use requests::Id;
        let identity = unsafe { ptr::addr_of!((*self.slot).identity).read() };
        Id::from_entry(identity, self.live.key)
    }

    pub fn method(&self) -> Method {
        unsafe { ptr::addr_of!((*self.slot).method).read() }
    }
}

impl<'a, 'd, X: Plan<'d, ID>, O: credit::Origin, const ID: u8> Input<'a, 'd, X, O, ID> {
    pub fn wait<const ROTATE: bool>(
        mut self,
        input: credit::raw::Loan<slot::Occupied<'_, super::Incoming<'d, X, ID>>, O>,
        work: InputWork,
    ) -> Option<requests::Id> {
        use crate::manifold::server::raw::Entry;
        input.into_uninit();
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        match work {
            InputWork::NeedInput => {
                let id = self.id();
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
        _: credit::raw::Loan<slot::Vacant<'a, super::Incoming<'d, X, ID>>, O>,
    ) -> server::raw::Occupied<'a, 'd, X::App, X::Retention, ID> {
        self.live
    }

    /// # Safety
    /// The initialized incoming product has this route's admitted buffered layout.
    /// METHOD describes the admitted request's response semantics.
    pub unsafe fn finish_body<'scope, const STREAM: bool, R, S, Q, T: Copy, const METHOD: u8>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, super::Incoming<'d, X, ID>>, O>,
        ready: T,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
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
    {
        let mut input = input.into_uninit();
        if let Err(error) = unsafe { super::Buffered::<'d, T, Q, admit::Open>::buffer(&mut input) }
        {
            return self.end_error(unsafe { input.assume_init() }, ledger, native, error);
        }
        let pointer = input
            .as_mut_ptr()
            .cast::<super::Buffered<'d, T, Q, admit::Buffered>>();
        if STREAM {
            unsafe { ptr::addr_of_mut!((*pointer.as_ptr()).tag).write(ready) };
            let input = unsafe { input.assume_init() };
            let _ = self.wait::<true>(input, InputWork::PollRequired);
        } else {
            let input = unsafe { input.project(pointer) };
            let (head, body) = decode::raw::Buffered::take(input);
            unsafe {
                self.respond::<false, R, S, Q, METHOD>(body, head, app, ledger, native);
            }
        }
    }

    pub fn step_error<'scope, E: Debug>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, super::Incoming<'d, X, ID>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        error: E,
        code: ErrorCode,
    ) {
        use body::Error;
        use life::exchange::Id;
        let id = self.id();
        let flow = Id::new(native.handle, id.stream_id());
        let released = <X::App as super::Application<'d, ID>>::release(input)
            .try_abandon(ledger, native.life.body(flow));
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
            selected.remove::<false>();
            native.rejected(id, resident, code);
        }
    }

    pub fn push_error<'scope, E>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, super::Incoming<'d, X, ID>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        error: E,
        code: ErrorCode,
    ) {
        use crate::manifold::server::raw::Entry;
        use life::exchange::Id;
        let id = self.id();
        drop(error);
        let Some(resident) = native.reject_input(id, code) else {
            input.into_uninit();
            unsafe {
                ptr::addr_of_mut!((*self.slot).entry)
                    .cast::<Entry>()
                    .write(Entry::Incoming(()))
            };
            return;
        };
        let flow = Id::new(native.handle, id.stream_id());
        let result = <X::App as super::Application<'d, ID>>::release(input)
            .try_abandon(ledger, native.life.body(flow));
        self.live.remove::<true>();
        match result {
            Ok(()) => native.rejected(id, resident, code),
            Err(error) => native.close(Error::from(error).code()),
        }
    }

    pub fn end_error<'scope>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, super::Incoming<'d, X, ID>>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        error: body::Error,
    ) {
        use life::exchange::Id;
        let id = self.id();
        let flow = Id::new(native.handle, id.stream_id());
        let released = <X::App as super::Application<'d, ID>>::release(input)
            .try_abandon(ledger, native.life.body(flow));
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
            selected.remove::<false>();
            native.rejected(id, resident, code);
        }
    }
    /// # Safety
    /// Body is the initialized buffered field of this root, and head belongs to the same request.
    /// METHOD describes the admitted request's response semantics.
    pub unsafe fn respond<'scope, const INITIAL: bool, R, S, Q, const METHOD: u8>(
        self,
        body: credit::raw::Loan<slot::Occupied<'_, super::Inbound<'d, Q, admit::Buffered>>, O>,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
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
    {
        use crate::manifold::owners::Projection;
        let id = self.id();
        let body = {
            let mut evidence = native.evidence(id);
            body.admit(ledger, &mut evidence)
        };
        let mut output = MaybeUninit::uninit();
        let response = native.dispatch::<R, S, Q, (), METHOD>(
            id,
            Method::Other,
            (head, body),
            app,
            (),
            slot::Vacant::new(&mut output),
        );
        let entry = unsafe { ptr::addr_of_mut!((*self.slot).entry) };
        let mut selected = self.live;
        match response {
            Ok((reply, _)) => {
                let _ =
                    unsafe { selected.publish::<false, _>(entry.cast(), id, reply, false, native) };
            }
            Err(error) if INITIAL => {
                selected.reserve();
                let code = native.error(id, error);
                selected.reject_input(code, native);
            }
            Err(error) => {
                selected.remove::<true>();
                let code = native.error(id, error);
                Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
                native.retired(id, false);
            }
        }
    }
}

impl<'a, 'd, X: Plan<'d, ID>, O: credit::Origin, const ID: u8> Input<'a, 'd, X, O, ID, true> {
    pub fn vacant(self) -> server::raw::Occupied<'a, 'd, X::App, X::Retention, ID> {
        self.live
    }

    pub fn body(
        self,
        ledger: &credit::raw::Ledger<'_, O>,
    ) -> super::BodyParts<'a, 'd, X, O, ID, &'a mut MaybeUninit<super::Incoming<'d, X, ID>>> {
        let place = unsafe { ptr::addr_of_mut!((*self.slot).entry) };
        let payload = unsafe {
            ptr::addr_of_mut!(
                (*place.cast::<super::Payload<MaybeUninit<super::Incoming<'d, X, ID>>>>()).value
            )
        };
        // SAFETY: the reserved row and ledger were issued by this account together.
        let body = unsafe { ledger.bind_mut(&mut *payload) };
        (
            Input {
                live: self.live,
                slot: self.slot,
                origin: self.origin,
            },
            body,
        )
    }

    /// # Safety
    /// Both tags name the admitted full products in this incoming root.
    /// METHOD describes the admitted request's response semantics.
    pub unsafe fn open_buffer<'scope, const STREAM: bool, R, S, Q, T: Copy, const METHOD: u8>(
        self,
        start: admit::Start,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        [open, ready]: [T; 2],
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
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
    {
        let (root, mut input) = self.body(ledger);
        let pointer = input.as_mut_ptr().cast::<super::Incoming<'d, X, ID>>();
        match unsafe { super::Buffered::<'d, T, Q, admit::Open>::start(input, start) } {
            ControlFlow::Continue(body) => {
                let place = pointer
                    .cast::<super::Buffered<'d, T, Q, admit::Open>>()
                    .as_ptr();
                // SAFETY: the body is initialized and these fields are disjoint in the admitted root.
                unsafe {
                    ptr::addr_of_mut!((*place).head).write(head);
                    ptr::addr_of_mut!((*place).tag).write(open);
                }
                let input = unsafe { body.project(pointer) };
                let _ = root.wait::<true>(input, InputWork::NeedInput);
            }
            ControlFlow::Break(body) => {
                if STREAM {
                    let place = pointer
                        .cast::<super::Buffered<'d, T, Q, admit::Buffered>>()
                        .as_ptr();
                    // SAFETY: the complete Buffered layout was admitted before initialization.
                    unsafe {
                        ptr::addr_of_mut!((*place).head).write(head);
                        ptr::addr_of_mut!((*place).tag).write(ready);
                    }
                    let input = unsafe { body.project(pointer) };
                    let _ = root.wait::<true>(input, InputWork::PollRequired);
                } else {
                    unsafe {
                        root.respond::<true, R, S, Q, METHOD>(body, head, app, ledger, native)
                    }
                }
            }
        }
    }
}
