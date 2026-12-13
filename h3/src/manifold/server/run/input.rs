use crate::{
    frame::ErrorCode,
    manifold::{
        owners::Projection,
        requests,
        server::{
            lane::Plan,
            run::receiver,
            task::ingress::head::{self, InputWork, Retirement},
        },
    },
};
use dope::core::driver::{route::KeyTag, schedule::clock::timer::Timer};
use dope_fiber::task::storage::fixed::{self, schedule::entry};
use dope_quic::stream::Retain;
use o3::{base::num::Epoch, depot::arena::slab::external, mem::slot};
use sark_core::{
    body::{self, admit, credit, flow},
    decode,
    manifold::{Invoke, Route, stream::Boundary, task},
    request,
    route::{Own, Schema},
};
use sark_http::{field::metadata::section::storage::Bytes, payload::response::Method, request::Id};
use std::{convert::Infallible, mem::MaybeUninit, num::NonZero, ops::ControlFlow, task::Poll};

type Buffer<'d, Q, P, O> = credit::Loan<super::Buffered<'d, Q, P>, O>;
type Dispatch<'a, 'ledger, 'native, 'scope, 'd, S, O, X, const ID: u8> = (
    &'a S,
    &'a mut credit::Ledger<'ledger, O>,
    &'a mut head::Head<'native, 'scope, 'd, X, ID>,
);
type Task<'d, H, C, P, O> =
    credit::Loan<slot::Product<(), Id<'d>, H, flow::Receiver<'d, C, (), Infallible, P>>, O>;
type Finished<'d, R, O> = Task<
    'd,
    <R as Own<'d, (), Infallible>>::Fields,
    <R as Own<'d, (), Infallible>>::Codec,
    admit::Finished,
    O,
>;

pub struct Input<
    'a,
    'd,
    X: Plan<'d, ID>,
    O: credit::Origin,
    const ID: u8,
    const VACANT: bool = false,
> {
    pub(super) live: super::Occupied<'a, 'd, X::App, X::Retention, ID, O>,
}

impl<'d, X: Plan<'d, ID>, O: credit::Origin, const ID: u8, const VACANT: bool>
    Input<'_, 'd, X, O, ID, VACANT>
{
    pub fn id(&self) -> requests::Id {
        self.live.id()
    }

    pub fn method(&self) -> Method {
        self.live.method
    }

    pub(super) fn restore(&mut self, input: super::Incoming<'d, X, ID, O>) {
        self.live.entry = super::Entry::Incoming(input);
    }

    pub fn wait<const ROTATE: bool>(
        mut self,
        input: super::Incoming<'d, X, ID, O>,
        work: InputWork,
    ) -> Option<requests::Id> {
        self.restore(input);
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

    pub fn respond<R, S, Q, const METHOD: u8>(
        self,
        input: Buffer<'d, Q, admit::Buffered, O>,
        app: &S,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::Buffer<'d>,
    {
        let id = self.id();
        let ((), head, body) = input.into_parts();
        let body = body.admit(ledger, &mut native.evidence(id));
        let mut output = MaybeUninit::uninit();
        let response = native.dispatch::<R, S, Q, (), METHOD>(
            id,
            Method::Other,
            (head, body),
            app,
            (),
            slot::Vacant::new(&mut output),
        );
        let mut selected = self.live;
        match response {
            Ok((reply, _)) => {
                let _ = selected.publish(id, reply, false, native);
            }
            Err(error) if VACANT => {
                selected.reserve();
                let (code, outcome) = head::abort(native, id, error);
                selected.refuse(code, outcome, native);
            }
            Err(error) => {
                selected.remove();
                let (code, outcome) = head::abort(native, id, error);
                Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
                native.retired(id, Retirement::Removed { discard: false }, outcome);
            }
        }
    }
}

impl<'a, 'd, X: Plan<'d, ID>, O: credit::Origin, const ID: u8> Input<'a, 'd, X, O, ID, true> {
    pub fn vacant(self) -> super::Occupied<'a, 'd, X::App, X::Retention, ID, O> {
        self.live
    }

    pub fn open_buffer<R, S, Q, const METHOD: u8>(
        self,
        start: admit::Start,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        open: impl FnOnce(Buffer<'d, Q, admit::Open, O>) -> super::Incoming<'d, X, ID, O>,
        ready: impl FnOnce(
            Buffer<'d, Q, admit::Buffered, O>,
        )
            -> Result<super::Incoming<'d, X, ID, O>, Buffer<'d, Q, admit::Buffered, O>>,
        (app, ledger, native): Dispatch<'_, '_, '_, '_, 'd, S, O, X, ID>,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::Buffer<'d>,
    {
        let (input, work) = match start {
            admit::Start::Open(track) => {
                let body = ledger.start::<Q::Body, (), Infallible>(track);
                (open(body.product((), head)), InputWork::NeedInput)
            }
            admit::Start::Finished(empty) => {
                let body = ledger.empty::<Q::Body, (), Infallible>(empty);
                match ready(body.product((), head)) {
                    Ok(input) => (input, InputWork::PollRequired),
                    Err(input) => {
                        return self.respond::<R, S, Q, METHOD>(input, app, ledger, native);
                    }
                }
            }
        };
        let _ = self.wait::<true>(input, work);
    }

    pub fn open_task<C: flow::Codec<'d>, H>(
        self,
        start: admit::Start,
        fields: H,
        id: Id<'d>,
        open: impl FnOnce(Task<'d, H, C, admit::Open, O>) -> super::Incoming<'d, X, ID, O>,
        closed: impl FnOnce(Task<'d, H, C, admit::Finished, O>) -> super::Incoming<'d, X, ID, O>,
        ledger: &credit::Ledger<'_, O>,
    ) {
        let input = match start {
            admit::Start::Open(track) => open(
                ledger
                    .open::<C, (), Infallible>(id, track)
                    .product(id, fields),
            ),
            admit::Start::Finished(empty) => closed(
                ledger
                    .finish::<C, (), Infallible>(id, empty)
                    .product(id, fields),
            ),
        };
        let _ = self.wait::<true>(input, InputWork::PollRequired);
    }
}

impl<'d, X: Plan<'d, ID>, O: credit::Origin, const ID: u8> Input<'_, 'd, X, O, ID> {
    pub fn late_data(
        self,
        input: super::Incoming<'d, X, ID, O>,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) {
        let code = ErrorCode::CODES.body(&body::Error::InputFinished);
        let id = self.id();
        super::Receiver::take(self.live, input).push_error(id, ledger, native, code);
    }

    pub fn end_error(
        self,
        input: super::Incoming<'d, X, ID, O>,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
        error: body::Error,
    ) {
        super::Receiver::take(self.live, input).end_error(ledger, native, error);
    }

    pub fn push_buffer<R, S, Q, const METHOD: u8>(
        mut self,
        mut input: Buffer<'d, Q, admit::Open, O>,
        open: impl FnOnce(Buffer<'d, Q, admit::Open, O>) -> super::Incoming<'d, X, ID, O>,
        ready: impl FnOnce(
            Buffer<'d, Q, admit::Buffered, O>,
        )
            -> Result<super::Incoming<'d, X, ID, O>, Buffer<'d, Q, admit::Buffered, O>>,
        (app, ledger, native): Dispatch<'_, '_, '_, '_, 'd, S, O, X, ID>,
        super::Data { source, boundary }: super::Data<'d>,
        buffers: &super::Buffers<'d>,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::Buffer<'d>,
        X::Recv: Retain<'d>,
    {
        let id = self.id();
        let bytes = match receiver::join(input.body(), id, ledger, native, source, buffers) {
            Ok(bytes) => bytes,
            Err(code) => {
                return super::Receiver::take(self.live, open(input))
                    .push_error(id, ledger, native, code);
            }
        };
        if let Err(error) = native
            .h3
            .ingress()
            .consumed(native.conn, id.stream_id(), bytes)
        {
            self.restore(open(input));
            return native.close(error.code());
        }
        if let Err(code) = native.progress(id, bytes, boundary) {
            self.restore(open(input));
            return native.close(code);
        }
        if boundary == Boundary::More {
            return self.restore(open(input));
        }
        self.finish_body::<R, S, Q, METHOD>(input, open, ready, (app, ledger, native));
    }

    pub fn finish_body<R, S, Q, const METHOD: u8>(
        self,
        input: Buffer<'d, Q, admit::Open, O>,
        open: impl FnOnce(Buffer<'d, Q, admit::Open, O>) -> super::Incoming<'d, X, ID, O>,
        ready: impl FnOnce(
            Buffer<'d, Q, admit::Buffered, O>,
        )
            -> Result<super::Incoming<'d, X, ID, O>, Buffer<'d, Q, admit::Buffered, O>>,
        (app, ledger, native): Dispatch<'_, '_, '_, '_, 'd, S, O, X, ID>,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::Buffer<'d>,
    {
        let ((), head, body) = input.into_parts();
        let body = match body.try_buffered() {
            Ok(body) => body,
            Err(rejected) => {
                let (body, error) = rejected.into_parts();
                return self.end_error(open(body.product((), head)), ledger, native, error);
            }
        };
        match ready(body.product((), head)) {
            Ok(input) => {
                let _ = self.wait::<true>(input, InputWork::PollRequired);
            }
            Err(input) => self.respond::<R, S, Q, METHOD>(input, app, ledger, native),
        }
    }

    pub fn push_task<C: flow::Codec<'d>, H>(
        self,
        mut input: Task<'d, H, C, admit::Open, O>,
        open: impl FnOnce(Task<'d, H, C, admit::Open, O>) -> super::Incoming<'d, X, ID, O>,
        closed: impl FnOnce(Task<'d, H, C, admit::Finished, O>) -> super::Incoming<'d, X, ID, O>,
        (ledger, native): (
            &mut credit::Ledger<'_, O>,
            &mut head::Head<'_, '_, 'd, X, ID>,
        ),
        super::Data { source, boundary }: super::Data<'d>,
        buffers: &super::Buffers<'d>,
    ) {
        let id = self.id();
        let bytes = match receiver::join(input.body(), id, ledger, native, source, buffers) {
            Ok(bytes) => bytes,
            Err(code) => {
                return super::Receiver::take(self.live, open(input))
                    .push_error(id, ledger, native, code);
            }
        };
        let input = match boundary {
            Boundary::More => open(input),
            Boundary::End => match try_close(input, open, closed) {
                Ok(input) => input,
                Err((input, error)) => {
                    let code = ErrorCode::CODES.body(&error);
                    return super::Receiver::take(self.live, input)
                        .push_error(id, ledger, native, code);
                }
            },
        };
        let _ = self.wait::<false>(input, InputWork::PollRequired);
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

    pub fn finish_task<C: flow::Codec<'d>, H>(
        self,
        input: Task<'d, H, C, admit::Open, O>,
        open: impl FnOnce(Task<'d, H, C, admit::Open, O>) -> super::Incoming<'d, X, ID, O>,
        closed: impl FnOnce(Task<'d, H, C, admit::Finished, O>) -> super::Incoming<'d, X, ID, O>,
        (ledger, native): (
            &mut credit::Ledger<'_, O>,
            &mut head::Head<'_, '_, 'd, X, ID>,
        ),
    ) {
        match try_close(input, open, closed) {
            Ok(input) => {
                let _ = self.wait::<true>(input, InputWork::PollRequired);
            }
            Err((input, error)) => self.end_error(input, ledger, native, error),
        }
    }

    pub fn poll_open<C: flow::Codec<'d>, H>(
        self,
        mut input: Task<'d, H, C, admit::Open, O>,
        open: impl FnOnce(Task<'d, H, C, admit::Open, O>) -> super::Incoming<'d, X, ID, O>,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
        budget: NonZero<usize>,
    ) -> ControlFlow<(), Option<requests::Id>> {
        let id = self.id();
        let progress = C::poll_open(input.body(), ledger, &mut native.evidence(id), budget);
        let work = match progress {
            Poll::Pending => InputWork::PollRequired,
            Poll::Ready(Ok(())) => InputWork::NeedInput,
            Poll::Ready(Err(error)) => {
                super::Receiver::take(self.live, open(input)).step_error(id, ledger, native, error);
                return ControlFlow::Break(());
            }
        };
        ControlFlow::Continue(self.wait::<true>(open(input), work))
    }

    pub fn poll_task<'brand, 'env, R, S, F, V, Case, K, const N: usize>(
        self,
        mut input: Finished<'d, R, O>,
        closed: impl FnOnce(Finished<'d, R, O>) -> super::Incoming<'d, X, ID, O>,
        (ledger, native): (
            &mut credit::Ledger<'_, O>,
            &mut head::Head<'_, '_, 'd, X, ID>,
        ),
        budget: NonZero<usize>,
        tasks: super::Tasks<'_, 'brand, 'd, F, Case, ID, N>,
        handler: task::Handler<'_, 'env, 'd, K, S>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        'd: 'env,
        R: Own<'d, (), Infallible>,
        Case: entry::Variant<F, Value = entry::Future<Case, V, Id<'d>>>,
        K: Copy + FnOnce((R::Ready, &'env S, Timer<'d>)) -> V,
        X::App: super::Application<
                'd,
                ID,
                Task = fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>,
            >,
    {
        let id = self.id();
        let mut evidence = native.evidence(id);
        let part = match flow::Codec::step_closed(input.body(), ledger, &mut evidence, budget) {
            Poll::Pending => {
                drop(evidence);
                return ControlFlow::Continue(
                    self.wait::<true>(closed(input), InputWork::PollRequired),
                );
            }
            Poll::Ready(Err(error)) => {
                drop(evidence);
                super::Receiver::take(self.live, closed(input))
                    .step_error(id, ledger, native, error);
                return ControlFlow::Break(());
            }
            Poll::Ready(Ok(part)) => part,
        };
        let sequence = input.get().prefix;
        let request = decode::State::request::<R, _, _, _, _>(input, part, ledger, &mut evidence);
        drop(evidence);
        tasks.start(self, id, request, sequence, handler, native)
    }
}

fn try_close<'d, C: flow::Codec<'d>, H, O: credit::Origin, I>(
    input: Task<'d, H, C, admit::Open, O>,
    open: impl FnOnce(Task<'d, H, C, admit::Open, O>) -> I,
    closed: impl FnOnce(Task<'d, H, C, admit::Finished, O>) -> I,
) -> Result<I, (I, body::Error)> {
    let (id, head, body) = input.into_parts();
    match body.try_close() {
        Ok(body) => Ok(closed(body.product(id, head))),
        Err(rejected) => {
            let (body, error) = rejected.into_parts();
            Err((open(body.product(id, head)), error))
        }
    }
}
