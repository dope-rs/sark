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
use dope::core::{BranchError, driver::schedule::clock::timer::Timer};
use dope_quic::stream::Retain;
use o3::mem::{Return, slot};
use sark_core::{
    body::{self, admit, credit, flow},
    http::payload::response::Method,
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
    request::Id,
    route::{Own, Schema},
};
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow};

type Failure = BranchError<ErrorCode, ErrorCode>;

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
        head: super::Projected<Q>,
        body: credit::Loan<super::Inbound<'d, Q, admit::Buffered>, O>,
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
        let body = body.admit(ledger, &mut native.evidence(id));
        let mut output = MaybeUninit::uninit();
        let mut selected = self.live;
        selected
            .row
            .transition(Transition::ResponseReady, native.now);
        match native.dispatch::<R, S, Q, (), METHOD>(
            id,
            Method::Other,
            (head, body),
            app,
            (),
            slot::Vacant::new(&mut output),
        ) {
            Ok((reply, _)) => {
                let _ = selected.publish(id, reply, false, native);
            }
            Err(ref error) => {
                let (code, outcome) = head::abort(native, id, error);
                if VACANT {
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
}

impl<'d, X: Plan<'d, ID>, O: credit::Origin, const ID: u8> Input<'_, 'd, X, O, ID> {
    pub fn advance<C: flow::Codec<'d>, const TASK: bool>(
        &mut self,
        body: credit::Loan<&mut flow::Receiver<'d, C, (), Infallible>, O>,
        data: Option<super::Data<'_, 'd>>,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> Result<(Boundary, Option<usize>), Failure>
    where
        X::Recv: Retain<'d>,
    {
        let Some(super::Data {
            source,
            boundary,
            buffers,
        }) = data
        else {
            return Ok((Boundary::End, None));
        };
        let id = self.id();
        let bytes = receiver::join(body, id, ledger, native, source, buffers)
            .map_err(BranchError::First)?;
        if TASK {
            return Ok((boundary, Some(bytes)));
        }
        native
            .h3
            .ingress()
            .consumed(native.conn, id.stream_id(), bytes)
            .map_err(|error| BranchError::Second(error.code()))?;
        native.progress(&mut self.live, bytes, boundary);
        Ok((boundary, None))
    }

    pub fn failed(
        mut self,
        input: super::Incoming<'d, X, ID, O>,
        error: Failure,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) {
        match error {
            BranchError::First(code) => {
                let id = self.id();
                super::Receiver::take(self.live, input).push_error(id, ledger, native, code);
            }
            BranchError::Second(code) => {
                self.restore(input);
                native.close(code);
            }
        }
    }

    pub fn end_error(
        self,
        input: super::Incoming<'d, X, ID, O>,
        error: body::Error,
        pushed: bool,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) {
        if pushed {
            self.failed(
                input,
                BranchError::First(ErrorCode::CODES.body(&error)),
                ledger,
                native,
            );
        } else {
            super::Receiver::take(self.live, input).end_error(ledger, native, error);
        }
    }

    pub fn received(
        mut self,
        input: super::Incoming<'d, X, ID, O>,
        bytes: Option<usize>,
        boundary: Boundary,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) {
        self.restore(input);
        if let Some(bytes) = bytes {
            self.live.queue::<false, false>();
            if let Err(error) =
                native
                    .h3
                    .ingress()
                    .release(native.conn, self.id().stream_id(), bytes)
            {
                return native.close(error.code());
            }
            native.progress(&mut self.live, bytes, boundary);
        } else if boundary == Boundary::End {
            self.live.queue::<false, true>();
        }
    }

    pub fn step_error<E: flow::Failure>(
        self,
        input: super::Incoming<'d, X, ID, O>,
        error: E,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) {
        let id = self.id();
        super::Receiver::take(self.live, input).step_error(id, ledger, native, error);
    }

    pub fn install<'env, R, S, P, V, Case, K, const N: usize>(
        self,
        sequence: Id<'d>,
        request: R::Ready,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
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
