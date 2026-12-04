use crate::{
    frame::ErrorCode,
    manifold::{
        self,
        encoder::{self, Encoder},
        requests,
        server::{self, deadline, deadline::state::State, failure, session::finish},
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
use std::{borrow::BorrowMut, convert::Infallible, mem::MaybeUninit, ops::ControlFlow};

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
    D: State<'d>,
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
        let change = match boundary {
            Boundary::More if bytes == 0 => return Ok(()),
            Boundary::More => Transition::BodyProgress,
            Boundary::End => Transition::InputFinished,
        };
        D::transition(self.deadline, id, change, self.now).map_err(Error::code)
    }

    pub fn admitted<G>(
        &mut self,
        input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID>,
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
        D::transition(self.deadline, id, change, self.now).map_err(Error::code)?;
        let flow = Id::new(self.handle, id.stream_id());
        self.life.observe(Event::HeadAdmitted(flow));
        if matches!(boundary, Boundary::End) {
            self.life.observe(Event::InputFinished(flow));
        }
        Ok(())
    }

    pub fn start<C: flow::raw::Buffer<'d>, G: credit::Origin>(
        &mut self,
        input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID>,
        length: Option<usize>,
        max: usize,
        limit: usize,
        boundary: Boundary,
    ) -> Result<admit::Start, ErrorCode> {
        let plan = admit::Plan::new(C::INTAKE.retention(), max, admit::Length::from_option(length));
        match plan.try_start(limit, boundary) {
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
        root: server::raw::Input<'input, 'd, A, O::Retention, G, ID>,
        input: credit::raw::Loan<&'input mut MaybeUninit<A::Incoming>, G>,
        code: ErrorCode,
    ) {
        let mut root = root.vacant(input.into_vacant());
        root.reserve();
        if CLOSE {
            self.close(code);
        } else {
            root.reject_input(code, self);
        }
    }

    pub fn input_end<G>(&mut self, input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID>)
    where
        G: credit::Origin,
    {
        use sark_core::life::exchange::Id;

        self.life.observe(Event::InputFinished(Id::new(
            self.handle,
            input.id().stream_id(),
        )));
    }

    pub fn evidence<'a, G>(
        &'a mut self,
        input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID>,
    ) -> O::Body<'a>
    where
        G: credit::Origin,
    {
        use sark_core::life::exchange::Id;

        self.life.body(Id::new(self.handle, input.id().stream_id()))
    }

    pub fn encoder<'a, 's>(
        &'a mut self,
        id: requests::Id,
        method: Method,
        output: slot::raw::Vacant<'s, encoder::Pending<'d, O::Retention>>,
        state: response::State,
    ) -> Encoder<'a, 's, 'd, A::Plan, (), O, id::Handle<id::Driver<'d>, ID>> {
        Encoder::new::<O, id::Handle<id::Driver<'d>, ID>>(
            self.h3.h3_mut(),
            id.target(),
            method,
            output,
            state,
        )
    }

    pub(in crate::manifold) fn dispatch<'body, 'out, R, S, Q, Storage>(
        &mut self,
        id: requests::Id,
        method: Method,
        body: slot::Occupied<
            'body,
            flow::raw::Receiver<
                'd,
                Q::Body,
                (),
                Infallible,
                admit::Buffered,
                <Q::Body as flow::raw::Buffer<'d>>::Parts,
            >,
        >,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        app: &S,
        storage: Storage,
        output: slot::raw::Vacant<'out, encoder::Pending<'d, O::Retention>>,
    ) -> Result<
        (
            slot::Occupied<'out, encoder::Pending<'d, O::Retention>>,
            Storage::Owner,
        ),
        Result<ErrorCode, crate::conn::Error>,
    >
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
        match D::transition(self.deadline, id, Transition::ResponseReady, self.now) {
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
            finish::retained(self.deadline, id, self.now)
        } else {
            finish::removed(self.h3, self.deadline, self.now, self.conn, id, false)
        };
        Id::new(self.handle, id.stream_id()).retire(self.life, Rejected);
        if let Err(error) = retired {
            self.close(error.code());
        }
    }

    pub(in crate::manifold) fn send<'pending>(
        &mut self,
        owner: slot::Occupied<'pending, encoder::Pending<'d, O::Retention>>,
        id: requests::Id,
    ) -> Result<
        ControlFlow<slot::Occupied<'pending, encoder::Pending<'d, O::Retention>>, response::State>,
        ErrorCode,
    > {
        use deadline::Error;
        use life::exchange::Id;
        let flow = Id::new(self.handle, id.stream_id());
        let sent = encoder::Pending::send(owner, self.h3.h3_mut(), id, self.life, flow)
            .map_err(|error| failure::response(self.life, self.handle, id, error))?;
        if matches!(&sent, ControlFlow::Continue(response::State::Streaming)) {
            D::transition(self.deadline, id, Transition::ResponseCommitted, self.now)
                .map_err(Error::code)?;
        }
        Ok(sent)
    }

    pub(in crate::manifold) fn status<'s>(
        &mut self,
        owner: slot::raw::Vacant<'s, encoder::Pending<'d, O::Retention>>,
        id: requests::Id,
        method: Method,
        code: status::Code,
    ) -> Result<slot::Occupied<'s, encoder::Pending<'d, O::Retention>>, ErrorCode> {
        Encoder::new::<O, id::Handle<id::Driver<'d>, ID>>(
            self.h3.h3_mut(),
            id.target(),
            method,
            owner,
            response::State::Complete(life::Outcome::Rejected),
        )
        .status(code)
        .map_err(|error| failure::response(self.life, self.handle, id, error))
    }
}
