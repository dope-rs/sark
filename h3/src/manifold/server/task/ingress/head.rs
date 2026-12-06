use crate::{
    conn::io::{self, replies::Pending},
    frame::ErrorCode,
    manifold::{
        self, Dispatched, Staged,
        encoder::{Encoder, pending::Initial},
        requests,
        server::{self, deadline, deadline::State, failure, session::retire},
    },
};
use dope::core::driver::schedule::clock;
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    errors::Code,
    stream::{Recv, release},
    wire::stream,
};
use o3::mem::slot;
use sark_core::{
    body::{admit, credit, flow},
    deadline::timeline::Transition,
    life::{self, Event, Outcome::Rejected},
    manifold::{
        Invoke, Route,
        stream::Boundary,
        task::response::{self, StreamSlot},
    },
    request,
    route::{self, Reject},
};
use sark_http::{
    field::metadata::{block, section::storage::Bytes},
    payload::response::{Method, status},
};
use std::{borrow::BorrowMut, convert::Infallible, ops::ControlFlow};

type Buffered<'d, C> = flow::raw::Receiver<
    'd,
    C,
    (),
    Infallible,
    admit::Buffered,
    <C as flow::raw::Buffer<'d>>::Parts,
>;
type Request<'body, 'd, Q> = (
    <<Q as route::Schema>::Head as request::Projection<Q>>::Data<Bytes>,
    slot::Occupied<'body, Buffered<'d, <Q as route::Schema>::Body>>,
);

#[derive(Clone, Copy, Debug)]
pub enum InputWork {
    NeedInput,
    PollRequired,
}

pub struct Head<'a, 'scope, 'd, A, O, D, B, const ID: u8>
where
    A: server::raw::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>,
    O::Retention: release::Mode,
    B: Recv,
{
    pub(in crate::manifold) h3: &'a mut manifold::Session<'d, A::Plan, block::Plan>,
    pub(in crate::manifold) deadline: &'a mut D,
    pub(in crate::manifold) life: &'a mut O,
    pub(in crate::manifold) conn: &'a mut scope::Access<'scope, 'd, ID, B>,
    pub(in crate::manifold) handle: id::Handle<id::Driver<'d>, ID>,
    pub(in crate::manifold) now: clock::Moment<'d>,
}

impl<'scope, 'd, A, O, D, B, const ID: u8> Head<'_, 'scope, 'd, A, O, D, B, ID>
where
    A: server::raw::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: release::Mode,
    D: State<'d>,
    B: Recv,
{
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
        use deadline::Error;
        use life::exchange::Id;
        let change = match boundary {
            Boundary::More if bytes == 0 => return Ok(()),
            Boundary::More => Transition::BodyProgress,
            Boundary::End => Transition::InputFinished,
        };
        self.deadline
            .transition(id, change, self.now)
            .map_err(Error::code)?;
        if boundary == Boundary::End {
            self.life
                .observe(Event::InputFinished(Id::new(self.handle, id.stream_id())));
        }
        Ok(())
    }

    pub fn admitted<G>(
        &mut self,
        input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID, true>,
        boundary: Boundary,
    ) -> Result<(), ErrorCode>
    where
        G: credit::Origin,
    {
        use sark_core::life::exchange::Id;

        use crate::manifold::server::deadline::Error;

        let id = input.id();
        let change = match boundary {
            Boundary::More => Transition::HeadAdmitted,
            Boundary::End => Transition::InputAdmitted,
        };
        self.deadline
            .transition(id, change, self.now)
            .map_err(Error::code)?;
        let flow = Id::new(self.handle, id.stream_id());
        self.life.observe(Event::HeadAdmitted(flow));
        if matches!(boundary, Boundary::End) {
            self.life.observe(Event::InputFinished(flow));
        }
        Ok(())
    }

    pub fn start<C: flow::raw::Buffer<'d>, G: credit::Origin>(
        &mut self,
        input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID, true>,
        length: Option<usize>,
        max: usize,
        buffers: &server::raw::Buffers<'d>,
        boundary: Boundary,
    ) -> Result<admit::Start, ErrorCode> {
        let plan = admit::Plan::new(
            C::INTAKE.retention(),
            max,
            admit::Length::from_option(length),
        );
        match plan.try_start(buffers.request.bytes, boundary) {
            Ok(start) => Ok(start),
            Err(error) => {
                if boundary == Boundary::End {
                    self.input_end(input);
                }
                Err(ErrorCode::from(&error))
            }
        }
    }

    pub fn fail_start<'input, const CLOSE: bool, G: credit::Origin>(
        &mut self,
        root: server::raw::Input<'input, 'd, A, O::Retention, G, ID, true>,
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

    pub fn input_end<G>(&mut self, input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID, true>)
    where
        G: credit::Origin,
    {
        use sark_core::life::exchange::Id;

        self.life.observe(Event::InputFinished(Id::new(
            self.handle,
            input.id().stream_id(),
        )));
    }

    pub(in crate::manifold::server) fn evidence(&mut self, id: requests::Id) -> O::Body<'_> {
        use sark_core::life::exchange::Id;

        self.life.body(Id::new(self.handle, id.stream_id()))
    }

    pub fn encoder<'a, 's>(
        &'a mut self,
        id: requests::Id,
        method: Method,
        output: slot::raw::Vacant<'s, Pending<'d, Initial<O::Retention>>>,
        state: response::State,
    ) -> Encoder<'a, 's, 'd, A::Plan, O::Retention> {
        Encoder::new(self.h3.h3_mut(), id.target(), method, output, state)
    }

    pub(in crate::manifold) fn dispatch<'body, 'out, R, S, Q, Storage>(
        &mut self,
        id: requests::Id,
        method: Method,
        (head, body): Request<'body, 'd, Q>,
        app: &S,
        storage: Storage,
        output: slot::raw::Vacant<'out, Pending<'d, Initial<O::Retention>>>,
    ) -> Dispatched<(Staged<'out, 'd, O::Retention>, Storage::Owner)>
    where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Storage: StreamSlot<R::Stream<'d>>,
        Q: route::Schema,
        'd: 'body,
        Q::Body: flow::raw::Buffer<'d> + 'body,
    {
        match self
            .deadline
            .transition(id, Transition::ResponseReady, self.now)
        {
            Err(error) => {
                let code = error.code();
                self.close(code);
                drop(head);
                drop(body);
                Err(Ok(code))
            }
            Ok(()) => match flow::raw::Receiver::complete(body) {
                Ok(mut value) => {
                    let response = self
                        .encoder(
                            id,
                            method,
                            output,
                            response::State::Complete(life::Outcome::Completed),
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
                    let code = ErrorCode::from(Reject::Unavailable);
                    drop(head);
                    drop(body);
                    Err(Ok(code))
                }
            },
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
            Err(error) => failure::response(self.life, self.handle, id, error),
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
    ) {
        use crate::manifold::owners::Projection;

        Projection::new(self.life, self.handle).reset_bound(self.conn, resident, code);
        self.retired(id, false);
    }

    pub(in crate::manifold) fn retired(&mut self, id: requests::Id, retained: bool) {
        use sark_core::life::exchange::Id;

        let retired = if retained {
            retire::retained(self.deadline, id, self.now)
        } else {
            retire::removed(self.h3, self.deadline, self.now, self.conn, id, false)
        };
        Id::new(self.handle, id.stream_id()).retire(self.life, Rejected);
        if let Err(code) = retired {
            self.close(code);
        }
    }

    pub(in crate::manifold) fn send<'pending>(
        &mut self,
        owner: Staged<'pending, 'd, O::Retention>,
        id: requests::Id,
    ) -> Result<ControlFlow<Staged<'pending, 'd, O::Retention>, response::State>, ErrorCode> {
        use deadline::Error;
        use life::exchange::Id;
        let flow = Id::new(self.handle, id.stream_id());
        let sent = io::raw::send::<O::Retention, _>(owner, self.h3.h3_mut(), id.target())
            .map_err(|error| failure::response(self.life, self.handle, id, error))?;
        let (initial, charge) = match sent {
            ControlFlow::Break(owner) => return Ok(ControlFlow::Break(owner)),
            ControlFlow::Continue(sent) => sent,
        };
        let state = initial.into_inner().committed(charge, self.life, flow);
        if matches!(state, response::State::Streaming) {
            self.deadline
                .transition(id, Transition::ResponseCommitted, self.now)
                .map_err(Error::code)?;
        }
        Ok(ControlFlow::Continue(state))
    }

    pub(in crate::manifold) fn status<'s>(
        &mut self,
        owner: slot::raw::Vacant<'s, Pending<'d, Initial<O::Retention>>>,
        id: requests::Id,
        method: Method,
        code: status::Code,
    ) -> Result<Staged<'s, 'd, O::Retention>, ErrorCode> {
        self.encoder(id, method, owner, response::State::Complete(Rejected))
            .status(code)
            .map_err(|error| failure::response(self.life, self.handle, id, error))
    }
}
