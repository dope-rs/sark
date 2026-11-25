use sark_core::body::{Policy, receive::raw::Receive};
use core::{convert::Infallible, ops::ControlFlow};

use conn::scope;
use dope::core::driver::schedule::clock;
use dope_quic::{conn, conn::id, stream, wire::stream::Id};
use o3::buffer::{resident, segments::Shape};
use requests::{book::claim, entries};
use sark_core::{
    body::{admit, buffered},
    deadline::timeline,
    decode::{
        exec, request,
        request::admit::{Start as _, Stop as _},
        state,
    },
    duplex, life,
    manifold::{
        stream::Boundary,
        task::{app::Runtime, response},
    },
};
use sark_http::payload::{
    response::{Method, status::Code},
};

use crate::{
    frame,
    manifold::{
        self, encoder, requests,
        server::{self, deadline, deadline::state::State, failure, rotation},
    },
};

/// The request transition has consumed its resident loan before session I/O resumes.
pub(in crate::manifold::server) enum Outcome {
    Done,
    Reject(frame::ErrorCode),
    Close(frame::ErrorCode),
}

pub(in crate::manifold::server) struct Head<'a, 'd, R, O, E, const ID: u8>
where
    R: Runtime<'d, Target = server::Handle<'d, ID>>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>,
    O::Retention: dope_quic::stream::release::Mode,
    E: State<'d>,
{
    pub(super) h3: &'a mut manifold::Session<'d, R::Plan>,
    pub(super) deadline: &'a mut E,
    pub(super) app: &'a R,
    pub(super) life: &'a mut O,
    pub(super) handle: id::Handle<id::Driver<'d>, ID>,
    pub(super) claim: claim::Claim<'a, 'd, R, O::Retention, Method>,
    pub(super) now: clock::Moment<'d>,
}

pub(super) fn finish<'d, R, O, L, E, B, const ID: u8, const RECONCILE: bool>(
    state: &mut server::Session<'d, R, L, E, O::Retention>,
    app: &R,
    life: &mut O,
    conn: &mut scope::Access<'_, ID, B, RECONCILE, resident::Shared<'d>>,
    handle: id::Handle<id::Driver<'d>, ID>,
    id: requests::Id,
    now: clock::Moment<'d>,
) where
    R: Runtime<'d, Target = server::Handle<'d, ID>>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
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

impl<'a, 'd, R, O, E, const ID: u8> Head<'a, 'd, R, O, E, ID>
where
    R: Runtime<'d, Target = server::Handle<'d, ID>>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    E: State<'d>,
{

    fn reject(self, error: requests::Error) -> Outcome {
        self.life.diagnostic(&error);
        Outcome::Reject(server::request_error_code(error))
    }

    fn status(self, code: Code) -> Outcome {
        let id = self.claim.id();
        self.claim.respond(code);
        match E::transition(
            self.deadline,
            id,
            timeline::Transition::ResponseReady,
            self.now,
        ) {
            Ok(()) => Outcome::Done,
            Err(error) => Outcome::Close(deadline::code(error)),
        }
    }

    fn build<S: state::TaskSlot<'d, R::Prepared>>(
        self,
        slot: S,
        mode: <S::Request as sark_core::route::Own>::Mode,
        start: admit::Start,
    ) -> Outcome
    where
        <R::Prepared as request::Prepared<'d>>::Family:
            state::Family<'d, R::Prepared, Native = R::Build>,
    {
        use sark_core::route::Mode as _;
        let (id, build) = match S::start(slot, self.app.sequence()) {
            Ok(build) => build,
            Err(sark_core::decode::dispatch::Error::Invalid(reject)) =>
                return self.status(reject.status()),
            Err(sark_core::decode::dispatch::Error::Busy | sark_core::decode::dispatch::Error::Sequence(_)) =>
                return Outcome::Reject(frame::ErrorCode::ExcessiveLoad),
            Err(sark_core::decode::dispatch::Error::Body(never)
                | sark_core::decode::dispatch::Error::Encode(never)) => match never {},
            Err(sark_core::decode::dispatch::Error::Pending
                | sark_core::decode::dispatch::Error::Moved
                | sark_core::decode::dispatch::Error::Unsupported) =>
                    return Outcome::Reject(frame::ErrorCode::Internal),
        };
        let receiver = match start {
            admit::Start::Open(open) => sark_core::body::stream::Stream::new(
                open, sark_core::body::flow::Construction::new(build),
            ),
            admit::Start::Finished(done) =>
                sark_core::body::stream::Stream::finished(done, build),
        };
        self.claim.into_entry().build(S::native(id, mode.into_native(receiver)));
        Outcome::Done
    }

    fn task(
        self,
        request: request::Admitted<exec::Task, R::Prepared, admit::Track<admit::Finished>>,
    ) -> Outcome {
        match self.claim.into_entry().task(request) {
            Ok(()) => Outcome::Done,
            Err(error) => Outcome::Reject(server::body_error_code(error.error().error())),
        }
    }

    fn duplex<K>(self, slot: K, done: Boundary) -> Outcome
    where
        K: state::Slot<'d, R::Prepared, Prepared = R::Prepared>,
    {
        let request = slot.admit::<exec::Duplex, _>(());
        match duplex::Application::try_open(self.app, request) {
            Ok((peer, ())) => match self.claim.connect(peer, done) {
                Ok(()) => Outcome::Done,
                Err(error) => {
                    self.life.diagnostic(&error);
                    Outcome::Reject(server::request_error_code(error))
                }
            },
            Err((error, ())) => {
                let code = match error {
                    duplex::OpenError::InvalidRequest(error) => R::reject(error).status(),
                    duplex::OpenError::Length => Code::BAD_REQUEST,
                    duplex::OpenError::Unsupported => Code::INTERNAL_SERVER_ERROR,
                };
                self.status(code)
            }
        }
    }
}

impl<'d, R, O, E, const ID: u8> state::Map<'d, R::Prepared, state::Admitted, entries::Receiving<'d>>
    for Head<'_, 'd, R, O, E, ID>
where
    R: Runtime<'d, Target = server::Handle<'d, ID>>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    E: State<'d>,
{
    type Break = Outcome;
    type Retained = Self;

    fn sync_open<S: state::Slot<'d, R::Prepared, Kind = exec::Sync>>(
        self,
        slot: S,
        body: admit::Track<admit::Open>,
    ) -> ControlFlow<Self::Break, (Self, S, <S::Body as Policy>::Receiving<'d, Shape<resident::Shared<'d>>>)> {
        ControlFlow::Continue((self, slot, <<S::Body as Policy>::Receiving<'d, Shape<resident::Shared<'d>>> as Receive<'d, Shape<resident::Shared<'d>>>>::new(body)))
    }

    fn sync_done<S: state::Slot<'d, R::Prepared, Kind = exec::Sync>>(
        self,
        slot: S,
        body: admit::Track<admit::Finished>,
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        ControlFlow::Break(self.sync(slot, body))
    }

    fn task_open<S: state::TaskSlot<'d, R::Prepared>>(
        self,
        slot: S,
        body: admit::Track<admit::Open>,
    ) -> ControlFlow<Self::Break, (Self, S, buffered::State<Shape<resident::Shared<'d>>>)> {
        match <<S::Request as sark_core::route::Own>::Mode as sark_core::route::Mode>::streaming() {
            Some(mode) =>
                ControlFlow::Break(self.build(slot, mode, admit::Start::Open(body))),
            None => ControlFlow::Continue((self, slot, buffered::State::new(body))),
        }
    }

    fn task_done<S: state::TaskSlot<'d, R::Prepared>>(
        self,
        slot: S,
        body: admit::Track<admit::Finished>,
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        match <<S::Request as sark_core::route::Own>::Mode as sark_core::route::Mode>::streaming() {
            Some(mode) =>
                ControlFlow::Break(self.build(slot, mode, admit::Start::Finished(body))),
            None => ControlFlow::Break(self.task(slot.admit(body))),
        }
    }

    fn duplex_open<S: state::Slot<'d, R::Prepared, Prepared = R::Prepared>>(
        self,
        slot: S,
        _: (),
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        ControlFlow::Break(self.duplex(slot, Boundary::More))
    }

    fn duplex_done<S: state::Slot<'d, R::Prepared, Prepared = R::Prepared>>(
        self,
        slot: S,
        _: (),
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        ControlFlow::Break(self.duplex(slot, Boundary::End))
    }

    fn reject_open<S: state::Slot<'d, R::Prepared>>(
        self,
        _: S,
        _: admit::Track<admit::Open>,
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        ControlFlow::Break(self.reject(requests::Error::Unsupported))
    }

    fn reject_done<S: state::Slot<'d, R::Prepared>>(
        self,
        _: S,
        _: admit::Track<admit::Finished>,
    ) -> ControlFlow<Self::Break, (Self, S, Infallible)> {
        ControlFlow::Break(self.reject(requests::Error::Unsupported))
    }
}

mod raw {
    use super::*;
    use std::ptr;
    use o3::mem::slot as storage;
    use crate::manifold::requests::entries::live::raw as resident;

    impl<'a, 'd, R, O, E, const ID: u8> Head<'a, 'd, R, O, E, ID>
    where
        R: Runtime<'d, Target = server::Handle<'d, ID>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: dope_quic::stream::release::Mode,
        E: State<'d>,
    {
        pub(in crate::manifold::server::task::ingress) fn begin(
            mut self,
            request: <R::Head as request::Head<'d>>::Start,
        ) -> Outcome {
            let id = self.claim.id();
            let method = self.claim.method();
            let place = ptr::from_mut(self.claim.reserved.entry_mut());
            // This Head owns the still-empty Reserved slot. No map or queue
            // operation runs until the selected reply owner has ended.
            unsafe { resident::stop(place) };
            let response = match 'response: {
                let request = {
                    let output: storage::Vacant<'_, encoder::Pending<'d, O::Retention>> =
                        unsafe { resident::vacant(place.cast::<u8>()) };
                    let destination = encoder::Encoder::resident::<O, id::Handle<id::Driver<'d>, ID>>(
                        self.h3.h3_mut(), id.target(), method, output,
                        response::State::Complete(life::Outcome::Rejected),
                    );
                    match request.admit(self.app, destination) {
                        ControlFlow::Continue(request) => {
                            unsafe { place.write(entries::Entry::Reserved) };
                            request
                        }
                        ControlFlow::Break(stop) => break 'response stop.into_result(),
                    }
                };
                return match state::Flow::map_retain(request, self) {
                    ControlFlow::Continue((this, request)) => {
                        this.claim.into_entry().buffer(request);
                        Outcome::Done
                    }
                    ControlFlow::Break(outcome) => outcome,
                };
            } {
                Ok(response) => response,
                Err(error) => {
                    unsafe { place.write(entries::Entry::Reserved) };
                    return Outcome::Reject(match error {
                        Ok(code) => code,
                        Err(cause) => failure::response(self.life, self.handle, id, cause),
                    });
                }
            };
            if let Err(error) = E::transition(
                self.deadline, id, timeline::Transition::ResponseReady, self.now,
            ) {
                encoder::Pending::discard(response, self.h3.h3_mut(), id);
                unsafe { place.write(entries::Entry::Reserved) };
                return Outcome::Close(deadline::code(error));
            }
            unsafe {
                place.write(entries::Entry::Closing(response.into_inner()));
            }
            self.claim.into_entry().ready();
            Outcome::Done
        }

        pub(super) fn sync<S: state::Slot<'d, R::Prepared, Kind = exec::Sync>>(
            mut self,
            slot: S,
            body: admit::Track<admit::Finished>,
        ) -> Outcome {
            let id = self.claim.id();
            let method = self.claim.method();
            let body = match S::Body::empty(body) {
                Ok(body) => body,
                Err(error) => {
                    let place = ptr::from_mut(self.claim.reserved.entry_mut());
                    unsafe { resident::stop(place) };
                    return Outcome::Reject(server::body_error_code(&error));
                }
            };
            let request = slot.finished::<state::Received<'d>>(body);
            if let Err(error) = E::transition(
                self.deadline, id, timeline::Transition::ResponseReady, self.now,
            ) {
                return Outcome::Close(deadline::code(error));
            }
            let place = ptr::from_mut(self.claim.reserved.entry_mut());
            unsafe { resident::stop(place) };
            let output: storage::Vacant<'_, encoder::Pending<'d, O::Retention>> =
                unsafe { resident::vacant(place.cast::<u8>()) };
            let destination = encoder::Encoder::resident::<O, id::Handle<id::Driver<'d>, ID>>(
                self.h3.h3_mut(), id.target(), method, output,
                response::State::Complete(life::Outcome::Completed),
            );
            match self.app.try_dispatch(request, destination) {
                Ok(response) => {
                    unsafe {
                        place.write(entries::Entry::Response(response.into_inner()));
                    }
                    self.claim.into_entry().ready();
                    Outcome::Done
                }
                Err(error) => {
                    unsafe { place.write(entries::Entry::Reserved) };
                    Outcome::Reject(match error {
                        Ok(code) => code,
                        Err(cause) => failure::response(self.life, self.handle, id, cause),
                    })
                }
            }
        }
    }
}
