use std::{convert::Infallible, pin};

use conn::{
    scope,
    stream::resident::{self, Handle},
};
use dope::core::driver::schedule::clock;
use dope_quic::{
    conn,
    conn::id,
    errors, stream,
    wire::stream::{Direction, Id},
};
use o3::{buffer::segments, depot::arena::hash::errors::Create};
use requests::{
    entries,
    exchange::{Reset, Stop},
};
use sark_core::{
    life::{self, Observer as _, exchange},
    manifold::stream::Boundary,
};
use sark_http::field::metadata::{
    block,
    section::{
        self,
        state::{RetainedHead, Selected},
    },
};
use session::{finish, input};

use crate::{
    conn::{event, io},
    frame,
    manifold::{
        self, Diagnostic, owners, requests,
        server::{
            self,
            deadline::state::State,
            failure, rotation, session,
            task::ingress::{dispatch, head},
        },
    },
};

enum Presence<'scope> {
    None,
    Active {
        handle: Handle<'scope>,
        identity: requests::Identity,
        slot: Option<u32>,
        finished: bool,
    },
    Other {
        handle: Handle<'scope>,
    },
}

enum Resolve {
    NotRequest,
    Unbound(requests::Identity),
    Stale(requests::Identity, u32),
}

enum Target<'scope> {
    Request {
        handle: Handle<'scope>,
        id: requests::Id,
    },
    Other(Handle<'scope>),
    Retired,
    None,
}

enum StopFailure<'scope> {
    Create {
        handle: Handle<'scope>,
        error: Create<entries::Tag>,
    },
    Binding(manifold::Error),
}

impl<'scope> Presence<'scope> {
    fn active(handle: Handle<'scope>, slot: Option<u32>, finished: bool) -> Self {
        let Some(identity) = requests::Identity::new(handle.local()) else {
            return Self::Other { handle };
        };
        Self::Active {
            handle,
            identity,
            slot,
            finished,
        }
    }
}

pub(in crate::manifold::server) struct Item<'a, 'scope, 'd, R, O, L, E, B, const ID: u8>
where
    R: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Recv,
{
    pub(in crate::manifold::server) state: &'a mut server::Session<'d, R, ID, L, E, O::Retention>,
    pub(in crate::manifold::server) app: pin::Pin<&'a mut R>,
    pub(in crate::manifold::server) life: &'a mut O,
    pub(in crate::manifold::server) conn: &'a mut scope::Access<'scope, 'd, ID, B>,
    pub(in crate::manifold::server) handle: id::Handle<id::Driver<'d>, ID>,
    pub(in crate::manifold::server) now: clock::Moment<'d>,
}

impl<'a, 'scope, 'd, R, O, L, E, B, const ID: u8> Item<'a, 'scope, 'd, R, O, L, E, B, ID>
where
    R: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Recv,
{
    pub(in crate::manifold::server) const fn new(
        state: &'a mut server::Session<'d, R, ID, L, E, O::Retention>,
        app: pin::Pin<&'a mut R>,
        life: &'a mut O,
        conn: &'a mut scope::Access<'scope, 'd, ID, B>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
    ) -> Self {
        Self {
            state,
            app,
            life,
            conn,
            handle,
            now,
        }
    }

    pub(in crate::manifold::server::task) fn step(mut self)
    where
        B: stream::Retain<'d>,
    {
        if self.conn.view().is_closing() {
            return;
        }
        let result = self.state.h3.ingress().poll(self.conn);
        let step = match result {
            Ok(step) => step,
            Err(error) => {
                self.failed(error);
                return;
            }
        };
        match step {
            io::Step::Item(event) => self.run(event),
            io::Step::More | io::Step::Idle => {}
        }
    }

    fn rejected(mut self, resident: Presence<'scope>, error: event::Rejection) {
        let (resident, id) = match self.resolve(&resident) {
            Ok(bound) => bound,
            Err(error) => {
                self.reject(error);
                return;
            }
        };
        let stream = id.stream_id();
        self.life.diagnostic(&error.into_error(stream));
        if let Err(error) = self.state.h3.ingress().reject(self.conn, stream) {
            manifold::close_connection_scoped(self.conn, error.code());
            return;
        }
        if let Err(error) =
            session::discard_response(&mut self.state.h3, self.life, self.handle, stream)
        {
            manifold::close_connection_scoped(self.conn, error.error_code());
            return;
        }
        let code = frame::ErrorCode::Message;
        if let Err(error) = self
            .conn
            .try_stop(resident, errors::Code::from_u16(code.wire_code()))
        {
            let error: manifold::Error = error.into();
            manifold::close_connection_scoped(self.conn, error.code());
            return;
        }
        owners::Projection::new(self.life, self.handle).reset_bound(self.conn, resident, code);
        self.retire(id, life::Outcome::Rejected);
    }

    fn run(
        mut self,
        event: event::Event<
            'd,
            Selected<R::Plan>,
            <R::Plan as section::Policy>::Block,
            event::Token,
            Id,
            block::Plan,
        >,
    ) where
        B: stream::Retain<'d>,
    {
        match event {
            event::Event::Headers { message, head } => {
                let handle = match manifold::flow::Ingress::<R::Plan, block::Plan>::identity(
                    self.conn,
                    message.stream_id(),
                ) {
                    Ok(handle) => handle,
                    Err(error) => {
                        drop(head);
                        self.failed(error);
                        return;
                    }
                };
                let resident = match self.selected(handle, message.boundary() == Boundary::End) {
                    Ok(resident) => resident,
                    Err(error) => {
                        drop(head);
                        self.selected_failure(error, message.boundary());
                        return;
                    }
                };
                self.headers(resident, message.boundary(), head);
            }
            event::Event::Trailers { message, head } => {
                let handle = match manifold::flow::Ingress::<R::Plan, block::Plan>::identity(
                    self.conn,
                    message.stream_id(),
                ) {
                    Ok(handle) => handle,
                    Err(error) => {
                        drop(head);
                        self.failed(error);
                        return;
                    }
                };
                let resident = match self.selected(handle, message.boundary() == Boundary::End) {
                    Ok(resident) => resident,
                    Err(error) => {
                        drop(head);
                        self.selected_failure(error, message.boundary());
                        return;
                    }
                };
                self.finish(resident, message.boundary());
                drop(head);
            }
            event::Event::Data { message, data } => {
                let handle = match manifold::flow::Ingress::<R::Plan, block::Plan>::identity(
                    self.conn,
                    message.stream_id(),
                ) {
                    Ok(handle) => handle,
                    Err(error) => {
                        drop(data);
                        self.failed(error);
                        return;
                    }
                };
                let resident = match self.selected(handle, message.boundary() == Boundary::End) {
                    Ok(resident) => resident,
                    Err(error) => {
                        drop(data);
                        self.selected_failure(error, message.boundary());
                        return;
                    }
                };
                io::ingress::schedule::Credit::new(self.state.h3.h3_mut()).delivered(handle.id());
                self.data(resident, message.boundary(), data);
            }
            event::Event::Finished { stream_id } => {
                let handle = match manifold::flow::Ingress::<R::Plan, block::Plan>::identity(
                    self.conn, stream_id,
                ) {
                    Ok(handle) => handle,
                    Err(error) => {
                        self.failed(error);
                        return;
                    }
                };
                let resident = match self.selected(handle, true) {
                    Ok(resident) => resident,
                    Err(error) => {
                        self.selected_failure(error, Boundary::End);
                        return;
                    }
                };
                let Some(resident) = self.terminal::<false>(resident) else {
                    return;
                };
                self.finish(resident, Boundary::End);
            }
            event::Event::Reset {
                stream_id,
                origin,
                released,
                ..
            } => {
                let handle = match origin {
                    event::Origin::Transport => {
                        match manifold::flow::Ingress::<R::Plan, block::Plan>::identity(
                            self.conn, stream_id,
                        ) {
                            Ok(handle) => handle,
                            Err(error) => {
                                self.failed(error);
                                return;
                            }
                        }
                    }
                    event::Origin::Wire => {
                        if Id::new(stream_id.raw()).is_none() {
                            self.failed(
                                crate::conn::Error::Identity {
                                    raw: stream_id.raw(),
                                }
                                .into(),
                            );
                        }
                        return;
                    }
                };
                if let Err(error) =
                    self.state
                        .h3
                        .ingress()
                        .reconcile(self.conn, handle.id(), released, 0)
                {
                    self.failed(error);
                    return;
                }
                let resident = match self.selected(handle, true) {
                    Ok(resident) => resident,
                    Err(error) => {
                        self.selected_failure(error, Boundary::End);
                        return;
                    }
                };
                let Some(resident) = self.terminal::<false>(resident) else {
                    return;
                };
                if let Ok((_, id)) = self.resolve(&resident) {
                    self.retire(id, life::Outcome::Cancelled);
                }
            }
            event::Event::Rejected { stream_id, error } => {
                let handle = match manifold::flow::Ingress::<R::Plan, block::Plan>::identity(
                    self.conn, stream_id,
                ) {
                    Ok(handle) => handle,
                    Err(error) => {
                        self.failed(error);
                        return;
                    }
                };
                let resident = match self.selected(handle, false) {
                    Ok(resident) => resident,
                    Err(error) => {
                        self.selected_failure(error, Boundary::More);
                        return;
                    }
                };
                self.rejected(resident, error);
            }
            event::Event::Stopped {
                stream_id, origin, ..
            } => match origin {
                event::Origin::Transport => {
                    let handle = match manifold::flow::Ingress::<R::Plan, block::Plan>::identity(
                        self.conn, stream_id,
                    ) {
                        Ok(handle) => handle,
                        Err(error) => {
                            self.failed(error);
                            return;
                        }
                    };
                    let resident = match self.selected(handle, false) {
                        Ok(resident) => resident,
                        Err(error) => {
                            self.selected_failure(error, Boundary::More);
                            return;
                        }
                    };
                    let Some(resident) = self.terminal::<true>(resident) else {
                        return;
                    };
                    self.stopped(resident, handle.id());
                }
                event::Origin::Wire => {
                    let Some(stream) = Id::new(stream_id.raw()) else {
                        self.failed(
                            crate::conn::Error::Identity {
                                raw: stream_id.raw(),
                            }
                            .into(),
                        );
                        return;
                    };
                    self.stopped(Presence::None, stream);
                }
            },
            event::Event::QpackCancelled { stream_id } => {
                let handle = match self.state.h3.ingress().cancel(
                    self.conn,
                    stream_id,
                    self.life,
                    self.handle,
                ) {
                    Ok(Some(handle)) => handle,
                    Ok(None) => return,
                    Err(error) => {
                        self.failed(error);
                        return;
                    }
                };
                let resident = match self.selected(handle, false) {
                    Ok(resident) => resident,
                    Err(error) => {
                        self.failed(error);
                        return;
                    }
                };
                let Some(resident) = self.terminal::<true>(resident) else {
                    return;
                };
                self.stopped(resident, stream_id);
            }
            event @ (event::Event::PushPromise { message, .. }
            | event::Event::PushHeaders { message, .. }
            | event::Event::PushTrailers { message, .. }
            | event::Event::PushData { message, .. }) => {
                let handle = match manifold::flow::Ingress::<R::Plan, block::Plan>::identity(
                    self.conn,
                    message.stream_id(),
                ) {
                    Ok(handle) => handle,
                    Err(error) => {
                        drop(event);
                        self.failed(error);
                        return;
                    }
                };
                if let Err(fault) = self.conn.try_slot(handle) {
                    drop(event);
                    self.selected_failure(fault.into(), message.boundary());
                    return;
                }
                drop(event);
                manifold::close_connection_scoped(self.conn, frame::ErrorCode::FrameUnexpected);
            }
            event::Event::CancelPush { .. } => {
                manifold::close_connection_scoped(self.conn, frame::ErrorCode::Id);
            }
            event::Event::Settings(_) | event::Event::GoAway { .. } => {}
        }
    }

    fn failed(&mut self, error: manifold::Error) {
        self.life.failure(failure::Event::Connection {
            conn: self.handle,
            error: &error,
        });
        manifold::close_connection_scoped(self.conn, error.code());
    }

    fn selected_failure(&mut self, error: manifold::Error, boundary: Boundary) {
        match boundary {
            Boundary::More => self.failed(error),
            Boundary::End => manifold::close_connection_scoped(self.conn, error.code()),
        }
    }

    fn selected(
        &mut self,
        handle: Handle<'scope>,
        finished: bool,
    ) -> Result<Presence<'scope>, manifold::Error> {
        let slot = self.conn.try_slot(handle)?;
        Ok(Presence::active(handle, slot, finished))
    }

    fn terminal<const STOPPED: bool>(
        &mut self,
        resident: Presence<'scope>,
    ) -> Option<Presence<'scope>> {
        if let Presence::Active {
            handle,
            slot: None,
            finished: true,
            ..
        }
        | Presence::Other { handle } = &resident
            && (!STOPPED
                || !io::ingress::schedule::Status::new(self.state.h3.h3()).retains(handle.local()))
        {
            if let Err(fault) = self.conn.try_release(*handle) {
                let error: manifold::Error = fault.into();
                manifold::close_connection_scoped(self.conn, error.code());
            }
            return None;
        }
        Some(resident)
    }

    fn headers(
        mut self,
        resident: Presence<'scope>,
        boundary: sark_core::manifold::stream::Boundary,
        head: RetainedHead<<R::Plan as section::Policy>::Block, Selected<R::Plan>, block::Plan>,
    ) {
        let id = match self.resolve(&resident) {
            Ok((_, id)) => id,
            Err(error) => {
                self.reject(error);
                return;
            }
        };
        dispatch::accept(self, id, boundary, head)
    }

    fn data(
        mut self,
        resident: Presence<'scope>,
        boundary: sark_core::manifold::stream::Boundary,
        data: Option<segments::raw::Data<'d, (), Infallible>>,
    ) where
        B: stream::Retain<'d>,
    {
        let error = match (self.resolve(&resident), data) {
            (Ok((_, id)), data) => return input::push(self, id, data, boundary),
            (Err(error), _) => error,
        };
        self.reject(error);
    }

    fn finish(mut self, resident: Presence<'scope>, boundary: Boundary) {
        let id = match self.resolve(&resident) {
            Ok((_, id)) => id,
            Err(error) => {
                self.reject(error);
                return;
            }
        };
        if matches!(boundary, Boundary::End) {
            head::finish(
                self.state,
                self.app.into_ref().get_ref(),
                self.life,
                self.conn,
                self.handle,
                id,
                self.now,
            );
        }
    }

    fn retire(mut self, id: requests::Id, outcome: life::Outcome) {
        let stream = id.stream_id();
        let span = exchange::Id::new(self.handle, stream);
        match self
            .state
            .requests
            .retire(id, &mut self.state.h3, self.app.as_mut(), self.life, span)
        {
            Ok(Reset::Cancelled) => {}
            Ok(Reset::Missing) => {
                if let Err(error) = finish::removed(
                    &mut self.state.h3,
                    &mut self.state.deadline,
                    self.now,
                    self.conn,
                    id,
                    false,
                ) {
                    manifold::close_connection_scoped(self.conn, error.code());
                }
                return;
            }
            Err(error) => {
                manifold::close_connection_scoped(self.conn, server::request_error_code(error));
                return;
            }
        }
        let retired = finish::removed(
            &mut self.state.h3,
            &mut self.state.deadline,
            self.now,
            self.conn,
            id,
            false,
        );
        span.retire(self.life, outcome);
        if let Err(error) = retired {
            manifold::close_connection_scoped(self.conn, error.code());
        }
    }

    fn stopped(mut self, resident: Presence<'scope>, stream: Id)
    where
        B: stream::Retain<'d>,
    {
        if io::ingress::schedule::Status::new(self.state.h3.h3()).rejected(stream) {
            return;
        }
        let target = match self.target(resident) {
            Ok(target) => target,
            Err(StopFailure::Create { handle, error }) => {
                finish::reject_new(self.state, self.life, self.conn, self.handle, handle, error);
                return;
            }
            Err(StopFailure::Binding(error)) => {
                manifold::close_connection_scoped(self.conn, error.code());
                return;
            }
        };
        match target {
            Target::Request { handle, id } => {
                let span = exchange::Id::new(self.handle, stream);
                let stop = match self.state.requests.stop::<_, _, true>(
                    id,
                    &mut self.state.h3,
                    self.app.as_mut(),
                    self.life,
                    self.conn,
                    handle,
                    span,
                ) {
                    Ok(stop) => stop,
                    Err(error) => {
                        manifold::close_connection_scoped(
                            self.conn,
                            server::request_error_code(error),
                        );
                        return;
                    }
                };
                match stop {
                    Stop::Task => {}
                    Stop::Exchange(bytes) => {
                        if let Err(error) =
                            self.state.h3.ingress().release(self.conn, stream, bytes)
                        {
                            manifold::close_connection_scoped(self.conn, error.code());
                            return;
                        }
                    }
                    Stop::Ignored => return,
                }
                if io::ingress::schedule::Status::new(self.state.h3.h3()).data_held(stream)
                    && let Err(error) = self.state.h3.ingress().resume(self.conn, stream)
                {
                    manifold::close_connection_scoped(self.conn, error.code());
                    return;
                }
                if let Err(error) = self.state.finish(
                    self.conn,
                    id,
                    self.life,
                    span,
                    life::Outcome::Cancelled,
                    self.now,
                ) {
                    manifold::close_connection_scoped(self.conn, error.code());
                }
            }
            Target::Other(handle) => entries::live::raw::stop_stream(self.conn, handle, stream),
            Target::Retired => {}
            Target::None => {
                if matches!(stream.direction(), Direction::Bidi) {
                    manifold::close_connection_scoped(self.conn, frame::ErrorCode::Internal);
                }
            }
        }
    }

    fn target(
        &mut self,
        resident: Presence<'scope>,
    ) -> Result<Target<'scope>, StopFailure<'scope>> {
        match resident {
            Presence::None => Ok(Target::None),
            Presence::Other { handle } => Ok(Target::Other(handle)),
            Presence::Active {
                handle,
                identity,
                slot,
                ..
            } => match slot {
                Some(slot) => match self.state.requests.entries.resolve(identity, slot, false) {
                    Some(id) => Ok(Target::Request { handle, id }),
                    None => self.stop_new(handle, identity),
                },
                None => self.stop_new(handle, identity),
            },
        }
    }

    fn stop_new(
        &mut self,
        handle: Handle<'scope>,
        identity: requests::Identity,
    ) -> Result<Target<'scope>, StopFailure<'scope>> {
        if self
            .conn
            .try_recv_eof(handle)
            .map_err(|error| StopFailure::Binding(error.into()))?
        {
            self.state
                .h3
                .ingress()
                .discard(self.conn, handle.id())
                .map_err(StopFailure::Binding)?;
            self.conn
                .try_release(handle)
                .map_err(|error| StopFailure::Binding(error.into()))?;
            return Ok(Target::Retired);
        }
        let id = match self.state.requests.entries.insert(identity, entries::Entry::Stopped) {
            Ok(id) => id,
            Err(error) => return Err(StopFailure::Create { handle, error }),
        };
        match self.conn.try_bind(handle, id.slot()) {
            Ok(resident::Bind::Added | resident::Bind::Present) => {
                Ok(Target::Request { handle, id })
            }
            Err(fault) => Err(StopFailure::Binding(fault.into())),
        }
    }

    fn reject(&mut self, error: Resolve) {
        if let Some(observer) = self.life.observer() {
            let cause = match error {
                Resolve::NotRequest => Diagnostic::ResolveNone,
                Resolve::Unbound(identity) => Diagnostic::Unbound {
                    stream: identity.stream_id().get(),
                    resident: identity.local().key().raw(),
                },
                Resolve::Stale(identity, slot) => Diagnostic::Stale {
                    stream: identity.stream_id().get(),
                    resident: identity.local().key().raw(),
                    slot,
                },
            };
            observer.diagnostic(&cause);
        }
        manifold::close_connection_scoped(self.conn, frame::ErrorCode::Internal);
    }

    fn resolve(
        &mut self,
        resident: &Presence<'scope>,
    ) -> Result<(Handle<'scope>, requests::Id), Resolve> {
        match resident {
            Presence::Active {
                handle,
                identity,
                slot: Some(slot),
                finished,
                ..
            } => self
                .state
                .requests
                .entries
                .resolve(*identity, *slot, *finished)
                .map(|id| (*handle, id))
                .ok_or(Resolve::Stale(*identity, *slot)),
            Presence::Active {
                identity,
                slot: None,
                ..
            } => Err(Resolve::Unbound(*identity)),
            Presence::None | Presence::Other { .. } => Err(Resolve::NotRequest),
        }
    }
}
