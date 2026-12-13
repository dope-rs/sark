use crate::{
    frame::ErrorCode,
    manifold::{
        requests,
        server::{
            Handle,
            lane::Plan,
            run::receiver,
            task::ingress::head::{self, InputWork, Retirement},
        },
    },
};
use dope::core::driver::schedule::clock::timer::Timer;
use dope_quic::stream::Retain;
use o3::mem::{Return, slot};
use sark_core::{
    body::{self, admit, credit, flow},
    decode,
    http::{field::metadata::section::storage::Bytes, payload::response::Method},
    life::{Event, Mode as _, Outcome, exchange},
    manifold::{
        Invoke, Route,
        deadline::timeline::Transition,
        stream::Boundary,
        task::{
            self,
            entry::{self, Install as _},
        },
    },
    request::{self, Id},
    route::{Own, Schema},
};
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
    pub(in crate::manifold::server) live:
        super::Occupied<'a, 'd, X::App, X::Retention, ID, O, X::Timers>,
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

    pub fn wait(
        mut self,
        input: super::Incoming<'d, X, ID, O>,
        work: InputWork,
    ) -> Option<requests::Id> {
        self.restore(input);
        match work {
            InputWork::NeedInput => {
                let id = self.id();
                self.live.idle();
                Some(id)
            }
            InputWork::PollRequired => {
                self.live.queue::<false, true>();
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
        let mut selected = self.live;
        selected
            .row
            .transition(Transition::ResponseReady, native.now);
        let response = native.dispatch::<R, S, Q, (), METHOD>(
            id,
            Method::Other,
            (head, body),
            app,
            (),
            slot::Vacant::new(&mut output),
        );
        match response {
            Ok((reply, _)) => {
                let _ = selected.publish(id, reply, false, native);
            }
            Err(ref error) => {
                let (code, outcome) = head::abort(native, id, error);
                if VACANT {
                    selected.reserve();
                    selected.refuse(code, outcome, native);
                } else {
                    selected.remove();
                    Retirement::Removed { discard: false }.reset(native, id, code, outcome);
                }
            }
        }
    }
}

impl<'a, 'd, X: Plan<'d, ID>, O: credit::Origin, const ID: u8> Input<'a, 'd, X, O, ID, true> {
    pub fn vacant(self) -> super::Occupied<'a, 'd, X::App, X::Retention, ID, O, X::Timers> {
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
        let _ = self.wait(input, work);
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
        let _ = self.wait(input, InputWork::PollRequired);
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
        native.progress(&mut self.live, bytes, boundary);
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
                let _ = self.wait(input, InputWork::PollRequired);
            }
            Err(input) => self.respond::<R, S, Q, METHOD>(input, app, ledger, native),
        }
    }

    pub fn push_task<C: flow::Codec<'d>, H>(
        mut self,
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
        self.restore(input);
        self.live.queue::<false, false>();
        if let Err(error) = native
            .h3
            .ingress()
            .release(native.conn, id.stream_id(), bytes)
        {
            return native.close(error.code());
        }
        native.progress(&mut self.live, bytes, boundary);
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
                let _ = self.wait(input, InputWork::PollRequired);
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
        ControlFlow::Continue(self.wait(open(input), work))
    }

    pub fn poll_task<'env, R, S, P, V, Case, K, const N: usize>(
        self,
        mut input: Finished<'d, R, O>,
        closed: impl FnOnce(Finished<'d, R, O>) -> super::Incoming<'d, X, ID, O>,
        (ledger, native): (
            &mut credit::Ledger<'_, O>,
            &mut head::Head<'_, '_, 'd, X, ID>,
        ),
        budget: NonZero<usize>,
        tasks: super::Tasks<'_, 'd, P, Case, N>,
        handler: task::Handler<'_, 'env, 'd, K, S>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        'd: 'env,
        R: Own<'d, (), Infallible>,
        P: entry::Scope<'d, Target = Handle<'d, ID>>,
        P::Value: From<entry::Future<Case, V, Id<'d>>>,
        K: Copy + FnOnce((R::Ready, &'env S, Timer<'d>)) -> V,
        X::App: super::Application<'d, ID, Queued = P::Value, Task = P::Task>,
    {
        let id = self.id();
        let mut evidence = native.evidence(id);
        let part = match flow::Codec::step_closed(input.body(), ledger, &mut evidence, budget) {
            Poll::Pending => {
                drop(evidence);
                return ControlFlow::Continue(self.wait(closed(input), InputWork::PollRequired));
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
        let (permit, quota, tag) = match tasks.try_admit(native.handle) {
            Ok(grant) => grant,
            Err(denial) => {
                drop(request);
                self.live.stop(false).reset(
                    native,
                    id,
                    ErrorCode::CODES.reject(denial),
                    Outcome::Rejected,
                );
                return ControlFlow::Break(());
            }
        };
        let (token, queued) = permit.install(
            P::Value::from(entry::Future {
                tag,
                future: (*handler.make)((request, *handler.state, *handler.timer)),
                id: sequence,
            }),
            Handle::from_request(native.handle, id),
        );
        Return::return_item(queued, ());
        quota.charge();
        let mut selected = self.live;
        selected.entry = super::Entry::Active(token);
        selected.idle();
        native.life.observe(Event::TaskAdmitted(exchange::Id::new(
            native.handle,
            id.stream_id(),
        )));
        selected
            .row
            .transition(Transition::HandlerStarted, native.now);
        ControlFlow::Break(())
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
