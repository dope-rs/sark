use crate::{
    conn::io::{replies::Pending, sealed},
    frame::ErrorCode,
    manifold::{
        self, Dispatched, Staged,
        encoder::{Encoder, pending::Initial},
        requests,
        server::{
            failure,
            lane::Plan,
            run,
            session::{Timers, retire},
        },
    },
};
use dope::core::driver::schedule::clock;
use dope_quic::{
    conn::{scope, stream::resident::Handle},
    errors::Code,
    wire::stream,
};
use o3::mem::slot;
use sark_core::{
    body::{admit, credit, flow},
    deadline::timeline::Transition,
    life::{self, Event, Mode, Outcome::Rejected},
    manifold::{
        Invoke, Route,
        stream::Boundary,
        task::{
            app::Spec,
            response::{self, StreamSlot},
        },
    },
    request,
    route::{self, Reject},
};
use sark_http::{
    field::{
        date,
        metadata::{block, section::storage::Bytes},
    },
    payload::response::{Method, status},
};
use std::{borrow::BorrowMut, convert::Infallible, mem::MaybeUninit, ops::ControlFlow};

type Buffered<'d, C> = flow::Receiver<'d, C, (), Infallible, admit::Buffered>;
type Request<'d, Q> = (
    <<Q as route::Schema>::Head as request::Projection<Q>>::Data<Bytes>,
    Buffered<'d, <Q as route::Schema>::Body>,
);

#[derive(Clone, Copy, Debug)]
pub enum InputWork {
    NeedInput,
    PollRequired,
}

pub(in crate::manifold) enum Retirement {
    Retained,
    Removed { discard: bool },
}

pub struct Head<'a, 'scope, 'd, X: Plan<'d, ID>, const ID: u8, Z = ()> {
    pub(in crate::manifold) h3:
        &'a mut manifold::Session<'d, <X::App as Spec<'d>>::Plan, block::Plan>,
    pub(in crate::manifold) deadline: &'a mut Timers<'d, X::Timers>,
    clock: &'a date::Sampled,
    pub(in crate::manifold) life: &'a mut X::Mode,
    pub(in crate::manifold) conn: &'a mut scope::Access<'scope, 'd, ID, X::Recv, 1, Z>,
    pub(in crate::manifold) handle: X::Conn,
    pub(in crate::manifold) now: clock::Moment<'d>,
}

pub(in crate::manifold::server) fn bind<'a, 'scope, 'd, X: Plan<'d, ID>, const ID: u8, Z>(
    h3: &'a mut manifold::Session<'d, <X::App as Spec<'d>>::Plan, block::Plan>,
    deadline: &'a mut Timers<'d, X::Timers>,
    clock: &'a date::Sampled,
    life: &'a mut X::Mode,
    conn: &'a mut scope::Access<'scope, 'd, ID, X::Recv, 1, Z>,
    handle: X::Conn,
    now: clock::Moment<'d>,
) -> Head<'a, 'scope, 'd, X::Scoped<'scope, Z>, ID, Z> {
    Head {
        h3,
        deadline,
        clock,
        life,
        conn,
        handle,
        now,
    }
}

pub(in crate::manifold) fn abort<'d, X: Plan<'d, ID>, const ID: u8>(
    native: &mut Head<'_, '_, 'd, X, ID>,
    id: requests::Id,
    error: Result<ErrorCode, crate::conn::Error>,
) -> (ErrorCode, life::Outcome) {
    match error {
        Ok(code) => (code, Rejected),
        Err(ref cause) => (
            failure::response(native.life, native.handle, id, cause),
            life::Outcome::Cancelled,
        ),
    }
}

impl<'scope, 'd, X: Plan<'d, ID>, const ID: u8> Head<'_, 'scope, 'd, X, ID> {
    pub(in crate::manifold) fn flow(&self) -> ControlFlow<()> {
        if self.conn.view().output().lifecycle.state.is_closing() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    pub(in crate::manifold) fn progress(
        &mut self,
        id: requests::Id,
        bytes: usize,
        boundary: Boundary,
    ) -> Result<(), ErrorCode> {
        use life::exchange::Id;
        let change = match boundary {
            Boundary::More if bytes == 0 => return Ok(()),
            Boundary::More => Transition::BodyProgress,
            Boundary::End => Transition::InputFinished,
        };
        self.deadline
            .stage(id.entry(), change, self.now)
            .map_err(ErrorCode::from)?;
        if boundary == Boundary::End {
            self.life
                .observe(Event::InputFinished(Id::new(self.handle, id.stream_id())));
        }
        Ok(())
    }

    pub fn admitted<G>(
        &mut self,
        input: &run::Input<'_, 'd, X, G, ID, true>,
        boundary: Boundary,
    ) -> Result<(), ErrorCode>
    where
        G: credit::Origin,
    {
        use sark_core::life::exchange::Id;

        let id = input.id();
        let change = match boundary {
            Boundary::More => Transition::HeadAdmitted,
            Boundary::End => Transition::InputAdmitted,
        };
        self.deadline
            .stage(id.entry(), change, self.now)
            .map_err(ErrorCode::from)?;
        let flow = Id::new(self.handle, id.stream_id());
        self.life.observe(Event::HeadAdmitted(flow));
        if matches!(boundary, Boundary::End) {
            self.life.observe(Event::InputFinished(flow));
        }
        Ok(())
    }

    pub fn start<C: flow::Buffer<'d>, G: credit::Origin>(
        &mut self,
        input: &run::Input<'_, 'd, X, G, ID, true>,
        length: Option<usize>,
        max: usize,
        buffers: &run::Buffers<'d>,
        boundary: Boundary,
    ) -> Result<admit::Start, ErrorCode> {
        match admit::Plan::try_framed::<C>(length, max, buffers.request.bytes, boundary) {
            Ok(start) => Ok(start),
            Err(error) => {
                if boundary == Boundary::End {
                    self.input_end(input);
                }
                Err(ErrorCode::CODES.body(&error))
            }
        }
    }

    pub fn fail_start<'input, const CLOSE: bool, G: credit::Origin>(
        &mut self,
        root: run::Input<'input, 'd, X, G, ID, true>,
        code: ErrorCode,
    ) {
        let mut root = root.vacant();
        root.reserve();
        if CLOSE {
            self.close(code);
        } else {
            root.reject_input(code, self);
        }
    }

    pub fn input_end<G>(&mut self, input: &run::Input<'_, 'd, X, G, ID, true>)
    where
        G: credit::Origin,
    {
        use sark_core::life::exchange::Id;

        self.life.observe(Event::InputFinished(Id::new(
            self.handle,
            input.id().stream_id(),
        )));
    }

    pub(in crate::manifold::server) fn evidence(
        &mut self,
        id: requests::Id,
    ) -> <X::Mode as Mode<X::Conn, stream::Id>>::Body<'_> {
        use sark_core::life::exchange::Id;

        self.life.body(Id::new(self.handle, id.stream_id()))
    }

    pub fn encoder<'a, 's>(
        &'a mut self,
        id: requests::Id,
        method: Method,
        output: slot::Vacant<'s, Pending<'d, Initial<X::Retention>>>,
        state: response::State,
    ) -> Encoder<'a, 's, 'd, <X::App as Spec<'d>>::Plan, X::Retention> {
        Encoder::new(
            self.h3.h3_mut(),
            self.conn.send_limit(),
            id.target(),
            method,
            output,
            state,
            (self.clock, self.now.into()),
        )
    }

    pub(in crate::manifold) fn dispatch<'out, R, S, Q, Storage, const METHOD: u8>(
        &mut self,
        id: requests::Id,
        method: Method,
        (head, body): Request<'d, Q>,
        app: &S,
        storage: Storage,
        output: slot::Vacant<'out, Pending<'d, Initial<X::Retention>>>,
    ) -> Dispatched<(Staged<'out, 'd, X::Retention>, Storage::Owner)>
    where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Storage: StreamSlot<R::Stream<'d>>,
        Q: route::Schema,
        Q::Body: flow::Buffer<'d>,
    {
        if self
            .deadline
            .stage(id.entry(), Transition::ResponseReady, self.now)
            .is_err()
        {
            self.close(ErrorCode::Internal);
            drop(head);
            drop(body);
            return Err(Ok(ErrorCode::Internal));
        }
        let mut place = MaybeUninit::uninit();
        let body = slot::Vacant::new(&mut place).insert(body);
        match flow::Receiver::complete(body) {
            Ok(mut value) => {
                let response = Encoder::<_, _, (), (), METHOD>::new(
                    self.h3.h3_mut(),
                    self.conn.send_limit(),
                    id.target(),
                    method,
                    output,
                    response::State::Complete(life::Outcome::Completed),
                    (self.clock, self.now.into()),
                )
                .dispatch::<R, S, _, Storage>(
                    head,
                    BorrowMut::borrow_mut(&mut value),
                    app,
                    storage,
                );
                drop(value);
                response
            }
            Err(failed) => {
                let (body, _error) = failed.into_parts();
                let code = ErrorCode::CODES.reject(Reject::Unavailable);
                drop(head);
                drop(body);
                Err(Ok(code))
            }
        }
    }

    pub fn close(&mut self, code: ErrorCode) {
        manifold::close_connection_scoped(self.conn, code);
    }

    pub fn error(
        &mut self,
        id: requests::Id,
        error: Result<ErrorCode, crate::conn::Error>,
    ) -> ErrorCode {
        match error {
            Ok(code) => code,
            Err(ref error) => failure::response(self.life, self.handle, id, error),
        }
    }

    pub(in crate::manifold) fn reject_input(
        &mut self,
        id: requests::Id,
        code: ErrorCode,
    ) -> Option<Handle<'scope>> {
        let resident = match self.h3.bind(self.conn, id.local()) {
            Ok(resident) => resident,
            Err(error) => {
                self.close(error.code());
                return None;
            }
        };
        if let Err(error) = self.h3.ingress().reject(self.conn, id.stream_id()) {
            self.life.diagnostic(&error);
            self.close(error.code());
            return None;
        }
        let code = Code::from_u16(code.wire_code());
        if let Err(error) = self.conn.sender().try_stop(resident, code) {
            let error: manifold::Error = error.into();
            self.close(error.code());
            return None;
        }
        Some(resident)
    }

    pub(in crate::manifold) fn rejected(
        &mut self,
        id: requests::Id,
        resident: Handle<'scope>,
        code: ErrorCode,
        outcome: life::Outcome,
    ) {
        use crate::manifold::owners::Projection;

        Projection::new(self.life, self.handle).reset_bound(self.conn, resident, code);
        self.retired(id, Retirement::Removed { discard: false }, outcome);
    }

    pub(in crate::manifold) fn retired(
        &mut self,
        id: requests::Id,
        fate: Retirement,
        outcome: life::Outcome,
    ) {
        use sark_core::life::exchange::Id;

        let retired = match fate {
            Retirement::Retained => retire::retained(self.deadline, id, self.now),
            Retirement::Removed { discard } => {
                retire::removed(self.h3, self.deadline, self.now, self.conn, id, discard)
            }
        };
        Id::new(self.handle, id.stream_id()).retire(self.life, outcome);
        if let Err(code) = retired {
            self.close(code);
        }
    }

    pub(in crate::manifold) fn send(
        &mut self,
        owner: &mut Pending<'d, Initial<X::Retention>>,
        id: requests::Id,
    ) -> Result<ControlFlow<(), response::State>, ErrorCode> {
        use life::exchange::Id;
        let flow = Id::new(self.handle, id.stream_id());
        let sent = sealed::send::<X::Retention, _>(owner, self.h3.h3_mut(), id.target())
            .map_err(|error| failure::response(self.life, self.handle, id, &error))?;
        use sealed::Admission;
        let (initial, charge) = match sent {
            Admission::Held => return Ok(ControlFlow::Break(())),
            Admission::Written(initial, charge) => (initial, charge),
            Admission::Cancelled => {
                return Ok(ControlFlow::Continue(response::State::Complete(
                    life::Outcome::Cancelled,
                )));
            }
        };
        let state = initial.committed(charge, self.life, flow);
        if matches!(state, response::State::Streaming) {
            self.deadline
                .stage(id.entry(), Transition::ResponseCommitted, self.now)
                .map_err(ErrorCode::from)?;
        }
        Ok(ControlFlow::Continue(state))
    }

    pub(in crate::manifold) fn status<'s>(
        &mut self,
        owner: slot::Vacant<'s, Pending<'d, Initial<X::Retention>>>,
        id: requests::Id,
        method: Method,
        code: status::Code,
    ) -> Result<Staged<'s, 'd, X::Retention>, ErrorCode> {
        self.encoder(id, method, owner, response::State::Complete(Rejected))
            .status(code)
            .map_err(|error| failure::response(self.life, self.handle, id, &error))
    }
}
