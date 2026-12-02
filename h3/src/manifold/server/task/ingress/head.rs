use std::{num::NonZero, ops::ControlFlow, pin::Pin};

use dope::core::driver::{
    self,
    schedule::{app, clock, ready},
};
use dope_quic::{
    conn::{self, id, scope},
    stream,
    wire::stream::Id,
};
use o3::{
    buffer::segments,
    mem::{quota, slot},
};
use sark_core::{
    body::credit,
    deadline::timeline,
    life::{self, exchange},
    manifold::{stream::Boundary, task::app::Spec},
};
use sark_http::field::metadata::{
    block,
    section::{
        self, rules,
        state::{RetainedHead, Selected},
    },
};

use crate::{
    frame,
    manifold::{
        self, encoder, owners, requests,
        requests::entries::live::Input,
        server::{self, deadline, deadline::state::State, failure, rotation, session::finish},
    },
};

pub enum Outcome {
    Done,
    Reject(frame::ErrorCode),
    Close(frame::ErrorCode),
}

#[derive(Clone, Copy, Debug)]
pub enum InputWork {
    NeedInput,
    PollRequired,
}

pub trait Application<'d, const ID: u8>: Spec<'d, Target = server::Handle<'d, ID>> {
    type Task;
    type Queued: sark_core::manifold::task::Storage<'d, Quotas = Self::Quotas>;
    type Quotas;

    fn poll_selected<'plane, 'call, 'scope, 'turn, O, L, E, B, Auth>(
        selected: o3::mem::Lease<
            dope::core::executor::task::storage::fixed::schedule::selected::State<
                'plane,
                'd,
                Self::Queued,
                server::Handle<'d, ID>,
                server::Handle<'d, ID>,
            >,
            o3::mem::lease::Open,
        >,
        context: dope::core::executor::task::context::Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quotas: &mut Self::Quotas,
        conns: dope_quic::runtime::mux::router::Set<
            'scope,
            'd,
            Auth,
            server::Session<'d, Self, ID, L, E, O::Retention>,
            ID,
            B,
        >,
        life: &mut O,
        build: bool,
        parent: ready::Target<'d>,
        now: clock::Moment<'d>,
    ) -> app::step::Flow
    where
        'd: 'call,
        'turn: 'call,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: stream::release::Mode,
        L: rotation::Policy<'d>,
        E: State<'d>,
        B: stream::Retain<'d>,
        Auth: dope_quic::runtime::mux::auth::Mode<'d, ID, Identity = id::Driver<'d>>;

    fn resume_selected(
        entry: dope::core::executor::task::storage::fixed::schedule::Entry<
            '_,
            'd,
            Self::Queued,
            server::Handle<'d, ID>,
            server::Handle<'d, ID>,
        >,
    ) -> bool;
    type Incoming: sark_core::decode::incoming::Incoming;

    fn rejection(
        error: &sark_core::manifold::task::Error<Self::Admission>,
    ) -> sark_core::route::Reject;

    fn register(
        self: Pin<&Self>,
        owner: ready::task::owner::Owner<Self::Target>,
    ) -> Result<(), Self::OwnerCause>;

    fn try_retire(
        self: Pin<&Self>,
        owner: ready::task::owner::Owner<Self::Target>,
    ) -> Result<(), Self::RetireCause>;

    fn has_work(self: Pin<&Self>, scope: ready::task::owner::Scope<Self::Target>) -> bool;

    fn wake(self: Pin<&mut Self>, scope: ready::task::owner::Scope<Self::Target>) -> bool;

    fn cancel(self: Pin<&mut Self>, task: Self::Task);

    fn resume(self: Pin<&mut Self>, task: &Self::Task) -> bool;

    fn h3_begin<'a, 'scope, G, O, D, B>(
        &self,
        head: RetainedHead<
            <Self::Plan as section::Policy>::Block,
            Selected<Self::Plan>,
            block::Plan,
        >,
        root: Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<&'a mut std::mem::MaybeUninit<Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        segments: &o3::buffer::segments::raw::Header<
            o3::buffer::storage::NonEmpty<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
        >,
        native: Head<'_, 'scope, 'd, Self::Plan, O, D, B, ID>,
        limit: usize,
        boundary: Boundary,
    ) -> Outcome
    where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: stream::release::Mode,
        D: State<'d>,
        B: stream::Recv;

    fn push_incoming<'a, 'scope, G, O, D, B>(
        root: Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<slot::Occupied<'a, Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: Head<'_, 'scope, 'd, Self::Plan, O, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), std::convert::Infallible>>,
        boundary: Boundary,
        request: credit::Limits,
        connection: credit::Limits,
    ) -> Option<InputWork>
    where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: stream::release::Mode,
        D: State<'d>,
        B: stream::Recv;

    fn finish_incoming<'a, 'scope, G, O, D, B>(
        &self,
        root: Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<slot::Occupied<'a, Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: Head<'_, 'scope, 'd, Self::Plan, O, D, B, ID>,
    ) where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: stream::release::Mode,
        D: State<'d>,
        B: stream::Recv;

    fn poll_incoming<'a, 'scope, G, O, D, B>(
        self: Pin<&mut Self>,
        root: Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<slot::Occupied<'a, Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: Head<'_, 'scope, 'd, Self::Plan, O, D, B, ID>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: stream::release::Mode,
        D: State<'d>,
        B: stream::Recv;

    fn drive_tasks<'scope, 'turn, O, L, E, B, A>(
        self: Pin<&mut Self>,
        conns: dope_quic::runtime::mux::router::Set<
            'scope,
            'd,
            A,
            server::Session<'d, Self, ID, L, E::State, O::Retention>,
            ID,
            B,
        >,
        life: &mut O,
        build: bool,
        parent: ready::Target<'d>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> quota::Admission<app::step::Flow>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: stream::release::Mode,
        L: rotation::Policy<'d>,
        E: deadline::Policy<'d>,
        E::State: State<'d>,
        B: stream::Retain<'d>,
        A: dope_quic::runtime::mux::auth::Mode<'d, ID, Identity = id::Driver<'d>>;
}

pub struct Head<'a, 'scope, 'd, P, O, D, B, const ID: u8>
where
    P: rules::Policy,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>,
    O::Retention: stream::release::Mode,
    D: State<'d>,
    B: stream::Recv,
{
    pub(in crate::manifold) h3:
        &'a mut manifold::Session<'d, P, sark_http::field::metadata::block::Plan>,
    pub(in crate::manifold) deadline: &'a mut D,
    pub(in crate::manifold) life: &'a mut O,
    pub(in crate::manifold) conn: &'a mut scope::Access<'scope, 'd, ID, B>,
    pub(in crate::manifold) handle: id::Handle<id::Driver<'d>, ID>,
    pub(in crate::manifold) now: clock::Moment<'d>,
}

impl<'scope, 'd, P, O, D, B, const ID: u8> Head<'_, 'scope, 'd, P, O, D, B, ID>
where
    P: rules::Policy,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: stream::release::Mode,
    D: State<'d>,
    B: stream::Recv,
{
    pub fn connection(&self) -> id::Handle<id::Driver<'d>, ID> {
        self.handle
    }

    pub fn start<C, A, G>(
        &mut self,
        input: &Input<'_, 'd, A, O::Retention, G, ID>,
        max: usize,
        length: Option<usize>,
        limit: usize,
        boundary: Boundary,
    ) -> Result<sark_core::body::admit::Start, server::Outcome>
    where
        C: sark_core::body::Buffer<'d>,
        A: Application<'d, ID, Plan = P>,
        G: credit::Origin,
    {
        let start = match sark_core::body::admit::Plan::new(
            C::INTAKE.retention(),
            max,
            sark_core::body::admit::Length::from_option(length),
        )
        .try_start(limit, boundary)
        {
            Ok(start) => start,
            Err(error) => {
                if matches!(boundary, Boundary::End) {
                    self.input_finished(input);
                }
                return Err(server::Outcome::Reject(server::body_error_code(&error)));
            }
        };
        match self.admitted(input, boundary) {
            Ok(()) => Ok(start),
            Err(code) => Err(server::Outcome::Close(code)),
        }
    }

    pub fn admitted<A, G>(
        &mut self,
        input: &Input<'_, 'd, A, O::Retention, G, ID>,
        boundary: Boundary,
    ) -> Result<(), frame::ErrorCode>
    where
        A: Application<'d, ID, Plan = P>,
        G: credit::Origin,
    {
        let id = input.id();
        let transition = match boundary {
            Boundary::More => timeline::Transition::HeadAdmitted,
            Boundary::End => timeline::Transition::InputAdmitted,
        };
        D::transition(self.deadline, id, transition, self.now).map_err(deadline::code)?;
        let flow = exchange::Id::new(self.handle, id.stream_id());
        self.life.observe(life::Event::HeadAdmitted(flow));
        if matches!(boundary, Boundary::End) {
            self.life.observe(life::Event::InputFinished(flow));
        }
        Ok(())
    }

    pub fn input_finished<A, G>(&mut self, input: &Input<'_, 'd, A, O::Retention, G, ID>)
    where
        A: Application<'d, ID, Plan = P>,
        G: credit::Origin,
    {
        self.life
            .observe(life::Event::InputFinished(exchange::Id::new(
                self.handle,
                input.id().stream_id(),
            )));
    }

    pub fn evidence<'a, A, G>(
        &'a mut self,
        input: &Input<'_, 'd, A, O::Retention, G, ID>,
    ) -> O::Body<'a>
    where
        A: Application<'d, ID, Plan = P>,
        G: credit::Origin,
    {
        self.life
            .body(exchange::Id::new(self.handle, input.id().stream_id()))
    }

    pub fn response_ready<A, G>(
        &mut self,
        input: &Input<'_, 'd, A, O::Retention, G, ID>,
    ) -> Result<(), frame::ErrorCode>
    where
        A: Application<'d, ID, Plan = P>,
        G: credit::Origin,
    {
        input.response_ready(self.deadline, self.now)
    }

    pub fn encoder<'a, 's, A, G>(
        &'a mut self,
        input: &Input<'_, 'd, A, O::Retention, G, ID>,
        initial: &'s mut encoder::Initial<O::Retention>,
    ) -> encoder::Encoder<'a, 's, 'd, P, (), O, id::Handle<id::Driver<'d>, ID>>
    where
        A: Application<'d, ID, Plan = P>,
        G: credit::Origin,
    {
        encoder::Encoder::deferred::<O, id::Handle<id::Driver<'d>, ID>>(
            self.h3.h3_mut(),
            input.id().target(),
            input.method(),
            initial,
        )
    }

    pub fn close(&mut self, code: frame::ErrorCode) {
        manifold::close_connection_scoped(self.conn, code);
    }

    pub(in crate::manifold) fn started(&mut self, id: requests::Id) {
        self.life
            .observe(life::Event::TaskAdmitted(exchange::Id::new(
                self.handle,
                id.stream_id(),
            )));
        if let Err(error) = D::transition(
            self.deadline,
            id,
            timeline::Transition::HandlerStarted,
            self.now,
        ) {
            self.close(deadline::code(error));
        }
    }

    pub(in crate::manifold) fn response_error(
        &mut self,
        id: requests::Id,
        error: Result<frame::ErrorCode, crate::conn::Error>,
    ) -> frame::ErrorCode {
        match error {
            Ok(code) => code,
            Err(error) => failure::response(self.life, self.handle, id, error),
        }
    }

    pub(in crate::manifold) fn reject_input(
        &mut self,
        id: requests::Id,
        code: frame::ErrorCode,
    ) -> Option<conn::stream::resident::Handle<'scope>> {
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
        let code = dope_quic::errors::Code::from_u16(code.wire_code());
        if let Err(error) = self.conn.try_stop(resident, code) {
            let error: manifold::Error = error.into();
            self.close(error.code());
            return None;
        }
        Some(resident)
    }

    pub(in crate::manifold) fn rejected(
        &mut self,
        id: requests::Id,
        resident: conn::stream::resident::Handle<'scope>,
        code: frame::ErrorCode,
    ) {
        owners::Projection::new(self.life, self.handle).reset_bound(self.conn, resident, code);
        self.retired(id, false);
    }

    pub(in crate::manifold) fn retired(&mut self, id: requests::Id, retained: bool) {
        let retired = if retained {
            finish::retained(self.deadline, id, self.now)
        } else {
            finish::removed(self.h3, self.deadline, self.now, self.conn, id, false)
        };
        exchange::Id::new(self.handle, id.stream_id()).retire(self.life, life::Outcome::Rejected);
        if let Err(error) = retired {
            self.close(error.code());
        }
    }

    pub(in crate::manifold) fn task_rejected<A: Application<'d, ID>>(
        &mut self,
        id: requests::Id,
        retained: bool,
        error: sark_core::manifold::task::Error<A::Admission>,
    ) {
        let code = match A::rejection(&error) {
            sark_core::route::Reject::Unavailable | sark_core::route::Reject::PayloadTooLarge => {
                frame::ErrorCode::ExcessiveLoad
            }
            sark_core::route::Reject::BadRequest => frame::ErrorCode::Message,
            sark_core::route::Reject::Internal => frame::ErrorCode::Internal,
        };
        owners::Projection::new(self.life, self.handle).reset(self.conn, id.target(), code);
        self.retired(id, retained);
    }
}

pub(super) fn finish<'d, R, O, L, E, B, const ID: u8>(
    state: &mut server::Session<'d, R, ID, L, E, O::Retention>,
    app: &R,
    life: &mut O,
    conn: &mut scope::Access<'_, 'd, ID, B>,
    handle: id::Handle<id::Driver<'d>, ID>,
    id: requests::Id,
    now: clock::Moment<'d>,
) where
    R: Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Recv,
{
    if let Err(error) = E::transition(
        &mut state.deadline,
        id,
        timeline::Transition::InputFinished,
        now,
    ) {
        manifold::close_connection_scoped(conn, deadline::code(error));
        return;
    }
    state.finish_input(app, life, conn, handle, id, now);
}
