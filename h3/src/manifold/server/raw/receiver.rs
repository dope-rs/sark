use crate::{
    frame::ErrorCode,
    manifold::{
        requests,
        server::{
            self,
            lane::Plan,
            task::ingress::head::{self, InputWork},
        },
    },
};
use dope::core::{
    driver::{route::KeyTag, schedule::clock::timer::Timer},
    executor::task::storage::fixed::{
        self,
        schedule::{self, queue},
    },
};
use dope_quic::stream::Retain;
use o3::{
    base::num::Epoch,
    depot::arena::slab::external,
    mem::{Return, slot},
};
use sark_core::{
    body::{admit, credit, flow},
    deadline::timeline::Transition,
    decode,
    life::{self, Event, Mode as _, exchange},
    manifold::{Invoke, Route, stream::Boundary, task},
    route::{Own, Schema},
};
use sark_http::request::Id;
use std::{
    convert::Infallible,
    num::NonZero,
    ops::ControlFlow,
    ptr::{self, NonNull},
    task::Poll,
};

pub struct Receiver<'a, 'd, X: Plan<'d, ID>, O: credit::Origin, const ID: u8> {
    pub(in crate::manifold::server::raw) root: server::raw::Input<'a, 'd, X, O, ID>,
    pub(in crate::manifold::server::raw) body:
        credit::raw::Loan<slot::Occupied<'a, super::Incoming<'d, X, ID>>, O>,
}

type Input<'d, T, H, C, P> =
    decode::raw::Buffered<T, H, flow::raw::Receiver<'d, C, (), Infallible, P>, Id<'d>>;

type Finished<'d, T, R> = Input<
    'd,
    T,
    <R as Own<'d, (), Infallible>>::Fields,
    <R as Own<'d, (), Infallible>>::Codec,
    admit::Finished,
>;

impl<'a, 'd, X: Plan<'d, ID>, O: credit::Origin, const ID: u8> Receiver<'a, 'd, X, O, ID> {
    pub fn into_parts(
        self,
    ) -> super::BodyParts<'a, 'd, X, O, ID, slot::Occupied<'a, super::Incoming<'d, X, ID>>> {
        (self.root, self.body)
    }

    pub fn as_mut_ptr(&mut self) -> NonNull<super::Incoming<'d, X, ID>> {
        self.body.as_mut_ptr()
    }

    /// # Safety
    /// The selected fields and tags belong to this exact generated task receiver.
    pub unsafe fn push_task<'scope, C: flow::raw::Codec<'d> + 'a, T: Copy, H>(
        self,
        tag: T,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        super::Data { source, boundary }: super::Data<'d>,
        buffers: &server::raw::Buffers<'d>,
    ) {
        use flow::PushError;
        let bytes = source.as_ref().map_or(0, |data| data.len().get());
        let (bound, mut input) = self.into_parts();
        let id = bound.id();
        let pointer = input.as_mut_ptr().cast::<Input<'d, T, H, C, admit::Open>>();
        let result = {
            let mut event = native
                .life
                .body(exchange::Id::new(native.handle, id.stream_id()));
            let root = &*native.h3.h3.ingress.segments;
            unsafe {
                flow::raw::Receiver::join(
                    &mut decode::raw::Buffered::body(input.reborrow().project(pointer)),
                    ledger,
                    &mut event,
                    source,
                    root,
                    buffers.request,
                    buffers.connection,
                )
            }
        };
        match result {
            Ok(()) => {
                let input = match boundary {
                    Boundary::More => input,
                    Boundary::End => {
                        let mut input = input.into_uninit();
                        if let Err(error) =
                            unsafe { Input::<'d, T, H, C, admit::Open>::close(&mut input, tag) }
                        {
                            let input = unsafe { input.assume_init() };
                            let code = ErrorCode::from(&error);
                            bound.push_error(input, ledger, native, error, code);
                            return;
                        }
                        unsafe { input.assume_init() }
                    }
                };
                let _ = bound.wait::<false>(input, InputWork::PollRequired);
                if let Err(error) = native
                    .h3
                    .ingress()
                    .release(native.conn, id.stream_id(), bytes)
                {
                    return native.close(error.code());
                }
                if let Err(code) = native.progress(id, bytes, boundary) {
                    native.close(code);
                }
            }
            Err(PushError::Body(error)) => {
                let code = ErrorCode::from(&error);
                bound.push_error(input, ledger, native, error, code);
            }
            Err(PushError::Codec(error)) => {
                let code = ErrorCode::from(flow::raw::Failure::reject(error.error()));
                bound.push_error(input, ledger, native, error, code);
            }
        }
    }

    /// # Safety
    /// Body and tag select this route's complete admitted buffered product.
    /// METHOD describes the admitted request's response semantics.
    pub unsafe fn push_buffer<'scope, const STREAM: bool, R, S, Q, T: Copy, const METHOD: u8>(
        self,
        ready: T,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        server::raw::Data { source, boundary }: server::raw::Data<'d>,
        buffers: &server::raw::Buffers<'d>,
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
        X::Recv: Retain<'d>,
    {
        use flow::PushError;
        let bytes = source.as_ref().map_or(0, |data| data.len().get());
        use life::exchange::Id;
        let (bound, mut input) = self.into_parts();
        let id = bound.id();
        let product = input
            .as_mut_ptr()
            .cast::<super::Buffered<'d, T, Q, admit::Open>>();
        let result = {
            let mut event = native.life.body(Id::new(native.handle, id.stream_id()));
            let root = &*native.h3.h3.ingress.segments;
            unsafe {
                flow::raw::Receiver::join(
                    &mut decode::raw::Buffered::body(input.reborrow().project(product)),
                    ledger,
                    &mut event,
                    source,
                    root,
                    buffers.request,
                    buffers.connection,
                )
            }
        };
        match result {
            Ok(()) => {}
            Err(PushError::Body(error)) => {
                let code = ErrorCode::from(&error);
                return bound.push_error(input, ledger, native, error, code);
            }
            Err(PushError::Codec(error)) => {
                let code = ErrorCode::from(flow::raw::Failure::reject(error.error()));
                return bound.push_error(input, ledger, native, error, code);
            }
        }
        if let Err(error) = native
            .h3
            .ingress()
            .consumed(native.conn, id.stream_id(), bytes)
        {
            let _ = bound.wait::<false>(input, InputWork::NeedInput);
            return native.close(error.code());
        }
        if let Err(code) = native.progress(id, bytes, boundary) {
            let _ = bound.wait::<false>(input, InputWork::NeedInput);
            return native.close(code);
        }
        if boundary == Boundary::More {
            let _ = bound.wait::<false>(input, InputWork::NeedInput);
            return;
        }
        unsafe {
            bound.finish_body::<STREAM, R, S, Q, T, METHOD>(input, ready, app, ledger, native);
        }
    }

    /// # Safety
    /// Body points to the selected open field inside this initialized incoming owner.
    pub unsafe fn poll_open<'scope, C: flow::raw::Codec<'d>>(
        self,
        body: NonNull<flow::raw::Receiver<'d, C, (), Infallible>>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        budget: NonZero<usize>,
    ) -> ControlFlow<(), Option<requests::Id>> {
        let (bound, mut input) = self.into_parts();
        let progress = {
            let mut evidence = native.evidence(bound.id());
            flow::raw::Codec::poll_open(
                unsafe { input.reborrow().project(body) },
                ledger,
                &mut evidence,
                budget,
            )
        };
        match progress {
            Poll::Pending => {
                ControlFlow::Continue(bound.wait::<true>(input, InputWork::PollRequired))
            }
            Poll::Ready(Ok(())) => {
                ControlFlow::Continue(bound.wait::<true>(input, InputWork::NeedInput))
            }
            Poll::Ready(Err(error)) => {
                let code = ErrorCode::from(flow::raw::Failure::reject(&error));
                bound.step_error(input, ledger, native, error, code);
                ControlFlow::Break(())
            }
        }
    }

    /// # Safety
    /// The body and fields select this root's initialized task variant.
    pub unsafe fn poll_task<'scope, 'brand, 'env, R, T: Copy, S, F, V, Case, K, const N: usize>(
        self,
        product: NonNull<Finished<'d, T, R>>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
        budget: NonZero<usize>,
        tasks: super::Tasks<'_, 'brand, 'd, F, Case, ID, N>,
        handler: task::Handler<'_, 'env, 'd, K, S>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        'd: 'env,
        R: Own<'d, (), Infallible>,
        Case: Copy + schedule::raw::Variant<F, Value = schedule::raw::Future<Case, V, Id<'d>>>,
        K: Copy + FnOnce((R::Ready, &'env S, Timer<'d>)) -> V,
        X::App: server::raw::Application<
                'd,
                ID,
                Task = fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>,
                Admission = queue::Error<server::Handle<'d, ID>>,
            >,
    {
        use crate::manifold::server::raw::Entry;
        use server::Handle;
        use task::Error::Admission;
        let (bound, mut input) = self.into_parts();
        let id = bound.id();
        let mut evidence = native.evidence(id);
        let part = match flow::raw::Codec::step_closed(
            decode::raw::Buffered::body(unsafe { input.reborrow().project(product) }),
            ledger,
            &mut evidence,
            budget,
        ) {
            Poll::Pending => {
                drop(evidence);
                return ControlFlow::Continue(bound.wait::<true>(input, InputWork::PollRequired));
            }
            Poll::Ready(Err(error)) => {
                drop(evidence);
                let code = ErrorCode::from(flow::raw::Failure::reject(&error));
                bound.step_error(input, ledger, native, error, code);
                return ControlFlow::Break(());
            }
            Poll::Ready(Ok(part)) => part,
        };
        let mut vacant = input.into_uninit();
        let product = vacant.as_mut_ptr().cast::<Finished<'d, T, R>>();
        let sequence = unsafe { ptr::addr_of!((*product.as_ptr()).prefix).read() };
        let request = decode::raw::Buffered::request::<R, O, _>(
            unsafe { vacant.reborrow().project(product).into_slot() },
            part,
            ledger,
            &mut evidence,
        );
        drop(evidence);
        let target = Handle::from_request(native.handle, id);
        let token = {
            let super::Tasks {
                scope,
                quota,
                parent,
                tag,
            } = tasks;
            let (permit, quota) =
                match super::Tasks::<_, Case, ID, N>::admit(scope, quota, parent, target) {
                    Ok(permit) => permit,
                    Err(error) => {
                        drop(request);
                        bound.vacant(vacant).reject(Admission(error), native);
                        return ControlFlow::Break(());
                    }
                };
            let (token, queued) = permit.start(
                tag,
                *handler.make,
                (request, *handler.state, *handler.timer),
                sequence,
                target,
            );
            Return::return_item(queued, ());
            quota.charge();
            token
        };
        let mut selected = bound.vacant(vacant);
        selected.entry = Entry::Active(token);
        selected.idle();
        {
            use sark_core::life::exchange::Id;

            native
                .life
                .observe(Event::TaskAdmitted(Id::new(native.handle, id.stream_id())));
            if native
                .deadline
                .stage(id.entry(), Transition::HandlerStarted, native.now)
                .is_err()
            {
                native.close(ErrorCode::Internal);
            }
        }
        ControlFlow::Break(())
    }
}
