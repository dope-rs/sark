use std::{ops::ControlFlow, pin};

use conn::{
    scope,
    stream::resident::{Bind, Handle},
};
use dope::core::driver::schedule::{clock, ready};
use dope_quic::{
    conn,
    conn::id,
    errors::Code,
    stream::{self, release},
    wire::stream::{Direction, Id},
};
use requests::Identity;
use requests::exchange::Stop;
use sark_core::{
    life::{
        self,
        Outcome::{Cancelled, Rejected},
    },
    manifold::stream::Boundary,
};
use sark_http::field::metadata::{
    block,
    section::{self, state::Selected},
};
use session::{Drive, egress::Work};

use crate::{
    conn::{
        Error,
        event::{self, Event, Origin},
        io::Step,
        io::ingress::schedule::{Credit, Status},
    },
    frame::ErrorCode,
    manifold::{
        self,
        flow::Ingress,
        owners::Projection,
        requests,
        server::{
            self,
            deadline::{Expire, state::State},
            failure,
            rotation::{self, Expired, Failure},
            session,
            task::ingress::head::Head,
        },
    },
};

pub(in crate::manifold::server) struct Item<'a, 'scope, 'd, R, O, L, E, B, const ID: u8>
where
    R: server::raw::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>,
    O::Retention: release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Recv,
{
    state: &'a mut server::Session<'d, R, ID, L, E, O::Retention>,
    app: pin::Pin<&'a mut R>,
    life: &'a mut O,
    conn: &'a mut scope::Access<'scope, 'd, ID, B>,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: clock::Moment<'d>,
}

impl<'a, 'scope, 'd, R, O, L, E, B, const ID: u8> Item<'a, 'scope, 'd, R, O, L, E, B, ID>
where
    R: server::raw::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: release::Mode,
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

    pub(in crate::manifold::server::task) fn step(&mut self)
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
            Step::Item(event) => self.run(event),
            Step::More | Step::Idle => {}
        }
    }

    fn rejected(
        &mut self,
        resident: Handle<'scope>,
        owner: Option<Identity>,
        slot: Option<u32>,
        error: event::Rejection,
    ) {
        let Some(id) = self.resolve(owner, slot, Boundary::More) else {
            failure::unbound(self.life, self.conn, owner, slot);
            return;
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
            manifold::close_connection_scoped(self.conn, error.code::<false>());
            return;
        }
        let code = ErrorCode::Message;
        if let Err(error) = self
            .conn
            .try_stop(resident, Code::from_u16(code.wire_code()))
        {
            let error: manifold::Error = error.into();
            manifold::close_connection_scoped(self.conn, error.code());
            return;
        }
        Projection::new(self.life, self.handle).reset_bound(self.conn, resident, code);
        self.state.requests.retire(
            id,
            self.app.as_mut(),
            Rejected,
            &mut Head {
                h3: &mut self.state.h3,
                deadline: &mut self.state.deadline,
                life: self.life,
                conn: self.conn,
                handle: self.handle,
                now: self.now,
            },
        );
    }

    fn run(
        &mut self,
        event: Event<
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
            Event::Headers { message, head } => {
                let handle =
                    match Ingress::<R::Plan, block::Plan>::identity(self.conn, message.stream_id())
                    {
                        Ok(handle) => handle,
                        Err(error) => {
                            drop(head);
                            self.failed(error);
                            return;
                        }
                    };
                let slot = match self.conn.try_slot(handle) {
                    Ok(slot) => slot,
                    Err(error) => {
                        drop(head);
                        self.fault(error.into(), message.boundary());
                        return;
                    }
                };
                let owner = Identity::new(handle.local());
                self.state.requests.begin(
                    owner,
                    slot,
                    message.boundary(),
                    head,
                    self.app.as_ref().get_ref(),
                    &mut self.state.rotation,
                    &mut Head {
                        h3: &mut self.state.h3,
                        deadline: &mut self.state.deadline,
                        life: self.life,
                        conn: self.conn,
                        handle: self.handle,
                        now: self.now,
                    },
                );
            }
            Event::Trailers { message, head } => {
                let handle =
                    match Ingress::<R::Plan, block::Plan>::identity(self.conn, message.stream_id())
                    {
                        Ok(handle) => handle,
                        Err(error) => {
                            drop(head);
                            self.failed(error);
                            return;
                        }
                    };
                let slot = match self.conn.try_slot(handle) {
                    Ok(slot) => slot,
                    Err(error) => {
                        drop(head);
                        self.fault(error.into(), message.boundary());
                        return;
                    }
                };
                let owner = Identity::new(handle.local());
                if message.boundary() == Boundary::End {
                    self.state.requests.finish_input(
                        owner,
                        slot,
                        self.app.as_ref().get_ref(),
                        &mut Head {
                            h3: &mut self.state.h3,
                            deadline: &mut self.state.deadline,
                            life: self.life,
                            conn: self.conn,
                            handle: self.handle,
                            now: self.now,
                        },
                    );
                } else if self.resolve(owner, slot, message.boundary()).is_none() {
                    failure::unbound(self.life, self.conn, owner, slot);
                }
                drop(head);
            }
            Event::Data { message, data } => {
                let handle =
                    match Ingress::<R::Plan, block::Plan>::identity(self.conn, message.stream_id())
                    {
                        Ok(handle) => handle,
                        Err(error) => {
                            drop(data);
                            self.failed(error);
                            return;
                        }
                    };
                let slot = match self.conn.try_slot(handle) {
                    Ok(slot) => slot,
                    Err(error) => {
                        drop(data);
                        self.fault(error.into(), message.boundary());
                        return;
                    }
                };
                let owner = Identity::new(handle.local());
                Credit::new(self.state.h3.h3_mut()).delivered(handle.id());
                self.state.requests.push(
                    owner,
                    slot,
                    self.app.as_ref().get_ref(),
                    data,
                    message.boundary(),
                    &mut Head {
                        h3: &mut self.state.h3,
                        deadline: &mut self.state.deadline,
                        life: self.life,
                        conn: self.conn,
                        handle: self.handle,
                        now: self.now,
                    },
                );
            }
            Event::Finished { stream_id: stream } => {
                let handle = match Ingress::<R::Plan, block::Plan>::identity(self.conn, stream) {
                    Ok(handle) => handle,
                    Err(error) => {
                        self.failed(error);
                        return;
                    }
                };
                let slot = match self.conn.try_slot(handle) {
                    Ok(slot) => slot,
                    Err(error) => {
                        self.fault(error.into(), Boundary::End);
                        return;
                    }
                };
                let owner = Identity::new(handle.local());
                if self.terminal(handle, owner, slot, Boundary::End).is_break() {
                    return;
                }
                self.state.requests.finish_input(
                    owner,
                    slot,
                    self.app.as_ref().get_ref(),
                    &mut Head {
                        h3: &mut self.state.h3,
                        deadline: &mut self.state.deadline,
                        life: self.life,
                        conn: self.conn,
                        handle: self.handle,
                        now: self.now,
                    },
                );
            }
            Event::Reset {
                stream_id: stream,
                origin,
                released,
                ..
            } => {
                let handle = match origin {
                    Origin::Transport => {
                        match Ingress::<R::Plan, block::Plan>::identity(self.conn, stream) {
                            Ok(handle) => handle,
                            Err(error) => {
                                self.failed(error);
                                return;
                            }
                        }
                    }
                    Origin::Wire => {
                        if Id::new(stream.raw()).is_none() {
                            self.failed(Error::Identity { raw: stream.raw() }.into());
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
                let slot = match self.conn.try_slot(handle) {
                    Ok(slot) => slot,
                    Err(error) => {
                        self.fault(error.into(), Boundary::End);
                        return;
                    }
                };
                let owner = Identity::new(handle.local());
                if self.terminal(handle, owner, slot, Boundary::End).is_break() {
                    return;
                }
                if let Some(id) = self.resolve(owner, slot, Boundary::End) {
                    self.state.requests.retire(
                        id,
                        self.app.as_mut(),
                        Cancelled,
                        &mut Head {
                            h3: &mut self.state.h3,
                            deadline: &mut self.state.deadline,
                            life: self.life,
                            conn: self.conn,
                            handle: self.handle,
                            now: self.now,
                        },
                    );
                }
            }
            Event::Rejected {
                stream_id: stream,
                error,
            } => {
                let handle = match Ingress::<R::Plan, block::Plan>::identity(self.conn, stream) {
                    Ok(handle) => handle,
                    Err(error) => {
                        self.failed(error);
                        return;
                    }
                };
                let slot = match self.conn.try_slot(handle) {
                    Ok(slot) => slot,
                    Err(error) => {
                        self.fault(error.into(), Boundary::More);
                        return;
                    }
                };
                let owner = Identity::new(handle.local());
                self.rejected(handle, owner, slot, error);
            }
            Event::Stopped {
                stream_id: stream,
                origin,
                ..
            } => match origin {
                Origin::Transport => {
                    let handle = match Ingress::<R::Plan, block::Plan>::identity(self.conn, stream)
                    {
                        Ok(handle) => handle,
                        Err(error) => {
                            self.failed(error);
                            return;
                        }
                    };
                    let slot = match self.conn.try_slot(handle) {
                        Ok(slot) => slot,
                        Err(error) => {
                            self.fault(error.into(), Boundary::More);
                            return;
                        }
                    };
                    let owner = Identity::new(handle.local());
                    if self
                        .terminal(handle, owner, slot, Boundary::More)
                        .is_continue()
                    {
                        self.stopped(handle, owner, slot, handle.id());
                    }
                }
                Origin::Wire => {
                    let Some(stream) = Id::new(stream.raw()) else {
                        self.failed(Error::Identity { raw: stream.raw() }.into());
                        return;
                    };
                    if !Status::new(self.state.h3.h3()).rejected(stream)
                        && matches!(stream.direction(), Direction::Bidi)
                    {
                        manifold::close_connection_scoped(self.conn, ErrorCode::Internal);
                    }
                }
            },
            Event::QpackCancelled { stream_id: stream } => {
                let handle =
                    match self
                        .state
                        .h3
                        .ingress()
                        .cancel(self.conn, stream, self.life, self.handle)
                    {
                        Ok(Some(handle)) => handle,
                        Ok(None) => return,
                        Err(error) => {
                            self.failed(error);
                            return;
                        }
                    };
                let slot = match self.conn.try_slot(handle) {
                    Ok(slot) => slot,
                    Err(error) => {
                        self.failed(error.into());
                        return;
                    }
                };
                let owner = Identity::new(handle.local());
                if self
                    .terminal(handle, owner, slot, Boundary::More)
                    .is_continue()
                {
                    self.stopped(handle, owner, slot, stream);
                }
            }
            event @ (Event::PushPromise { message, .. }
            | Event::PushHeaders { message, .. }
            | Event::PushTrailers { message, .. }
            | Event::PushData { message, .. }) => {
                let handle =
                    match Ingress::<R::Plan, block::Plan>::identity(self.conn, message.stream_id())
                    {
                        Ok(handle) => handle,
                        Err(error) => {
                            drop(event);
                            self.failed(error);
                            return;
                        }
                    };
                if let Err(fault) = self.conn.try_slot(handle) {
                    drop(event);
                    self.fault(fault.into(), message.boundary());
                    return;
                }
                drop(event);
                manifold::close_connection_scoped(self.conn, ErrorCode::FrameUnexpected);
            }
            Event::CancelPush { .. } => {
                manifold::close_connection_scoped(self.conn, ErrorCode::Id);
            }
            Event::Settings(_) | Event::GoAway { .. } => {}
        }
    }

    fn failed(&mut self, error: manifold::Error) {
        use crate::manifold::server::failure::Event;

        self.life.failure(Event::Connection {
            conn: self.handle,
            error: &error,
        });
        manifold::close_connection_scoped(self.conn, error.code());
    }

    fn fault(&mut self, error: manifold::Error, boundary: Boundary) {
        match boundary {
            Boundary::More => self.failed(error),
            Boundary::End => manifold::close_connection_scoped(self.conn, error.code()),
        }
    }

    fn terminal(
        &mut self,
        handle: Handle<'scope>,
        owner: Option<Identity>,
        slot: Option<u32>,
        boundary: Boundary,
    ) -> ControlFlow<()> {
        if (owner.is_none() || (slot.is_none() && boundary == Boundary::End))
            && (boundary == Boundary::End
                || !Status::new(self.state.h3.h3()).retains(handle.local()))
        {
            if let Err(fault) = self.conn.try_release(handle) {
                let error: manifold::Error = fault.into();
                manifold::close_connection_scoped(self.conn, error.code());
            }
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn stopped(
        &mut self,
        handle: Handle<'scope>,
        owner: Option<Identity>,
        slot: Option<u32>,
        stream: Id,
    ) where
        B: stream::Retain<'d>,
    {
        use sark_core::life::exchange::Id;

        if Status::new(self.state.h3.h3()).rejected(stream) {
            return;
        }
        let Some(owner) = owner else {
            server::raw::stop_stream(self.conn, handle, stream);
            return;
        };
        let id = match slot {
            Some(slot) => self
                .state
                .requests
                .entries
                .resolve(Some(owner), Some(slot), false)
                .map(|entry| entry.id()),
            None => None,
        };
        let id = match id {
            Some(id) => id,
            None => {
                let eof = match self.conn.try_recv_eof(handle) {
                    Ok(eof) => eof,
                    Err(error) => {
                        let error: manifold::Error = error.into();
                        manifold::close_connection_scoped(self.conn, error.code());
                        return;
                    }
                };
                if eof {
                    if let Err(error) = self.state.h3.ingress().discard(self.conn, stream) {
                        manifold::close_connection_scoped(self.conn, error.code());
                        return;
                    }
                    if let Err(error) = self.conn.try_release(handle) {
                        let error: manifold::Error = error.into();
                        manifold::close_connection_scoped(self.conn, error.code());
                    }
                    return;
                }
                let id = match self
                    .state
                    .requests
                    .entries
                    .insert(owner, server::raw::Entry::Stopped)
                {
                    Ok(id) => id,
                    Err(error) => {
                        self.state
                            .reject_new(self.life, self.conn, self.handle, handle, error);
                        return;
                    }
                };
                match self.conn.try_bind(handle, id.slot()) {
                    Ok(Bind::Added | Bind::Present) => id,
                    Err(error) => {
                        let error: manifold::Error = error.into();
                        manifold::close_connection_scoped(self.conn, error.code());
                        return;
                    }
                }
            }
        };
        let span = Id::new(self.handle, stream);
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
                manifold::close_connection_scoped(self.conn, error.code());
                return;
            }
        };
        match stop {
            Stop::Task => {}
            Stop::Exchange(bytes) => {
                if let Err(error) = self.state.h3.ingress().release(self.conn, stream, bytes) {
                    manifold::close_connection_scoped(self.conn, error.code());
                    return;
                }
            }
            Stop::Ignored => return,
        }
        if Status::new(self.state.h3.h3()).data_held(stream)
            && let Err(error) = self.state.h3.ingress().resume(self.conn, stream)
        {
            manifold::close_connection_scoped(self.conn, error.code());
            return;
        }
        if let Err(error) = self
            .state
            .finish(self.conn, id, self.life, span, Cancelled, self.now)
        {
            manifold::close_connection_scoped(self.conn, error.code());
        }
    }

    fn resolve(
        &mut self,
        owner: Option<Identity>,
        slot: Option<u32>,
        boundary: Boundary,
    ) -> Option<requests::Id> {
        self.state
            .requests
            .entries
            .resolve(owner, slot, boundary == Boundary::End)
            .map(|entry| entry.id())
    }

    pub(in crate::manifold::server) fn drive(&mut self, lifetime: &L, parent: ready::Target<'d>)
    where
        B: stream::Retain<'d>,
    {
        use crate::manifold::server::rotation::State;

        use crate::manifold::server::failure::Event;

        let state = &mut *self.state;
        let life = &mut *self.life;
        let conn = &mut *self.conn;
        let handle = self.handle;
        let now = self.now;
        let mut router = self.app.as_mut();
        let server::Session { h3, rotation, .. } = &mut *state;
        let rotation = State::expire(rotation, lifetime, h3, now);
        match rotation {
            Ok(None) => {}
            Ok(Some(Expired::Draining)) => {
                state.flush_h3(life, conn, handle);
                return;
            }
            Ok(Some(Expired::Closing)) => {
                manifold::close_connection_scoped(conn, ErrorCode::NoError);
                return;
            }
            Err(error) => {
                life.failure(Event::Connection {
                    conn: handle,
                    error: &error,
                });
                let code = match error {
                    Failure::Deadline { .. } => ErrorCode::Internal,
                    Failure::GoAway(error) => error.code::<false>(),
                };
                manifold::close_connection_scoped(conn, code);
                return;
            }
        }
        match state.expire_due(router.as_mut(), life, conn, handle, now) {
            Ok(Drive::Idle) => {}
            Ok(Drive::Progress) => return,
            Err(Expire::Target(error) | Expire::Credit(error) | Expire::Stop(error)) => {
                manifold::close_connection_scoped(conn, error.code());
                return;
            }
            Err(Expire::Request(error)) => {
                manifold::close_connection_scoped(conn, error.code());
                return;
            }
            Err(Expire::Schedule(error)) => {
                manifold::close_connection_scoped(conn, error.code());
                return;
            }
        }
        if Status::new(state.h3.h3()).cancelled(None) {
            self.step();
            return;
        }
        match state.egress_work() {
            Some(Work::Flush) => {
                state.flush_h3(life, conn, handle);
                return;
            }
            Some(Work::Resume) => {
                state.requests.entries.resume();
                return;
            }
            None => {}
        }
        let input =
            match server::raw::drive(state, router.as_mut(), life, conn, handle, now, parent) {
                ControlFlow::Break(()) => return,
                ControlFlow::Continue(input) => input,
            };
        if let Some(id) = input
            && Status::new(state.h3.h3()).data_held(id.stream_id())
            && let Err(error) = state.h3.ingress().resume(conn, id.stream_id())
        {
            manifold::close_connection_scoped(conn, error.code());
            return;
        }
        if Status::new(state.h3.h3()).has_work() {
            self.step();
        }
    }
}
