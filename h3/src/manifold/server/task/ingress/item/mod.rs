mod dispatch;

use std::{ops::ControlFlow, pin};

use conn::{
    scope,
    stream::resident::{Attach, Handle},
};
use dope::core::driver::schedule::{clock, ready};
use dope_quic::{conn, errors::Code, stream};
use o3::depot::arena::slab::key;
use requests::Identity;
use requests::exchange::Stop;
use sark_core::{
    deadline::control,
    life::{
        Mode as _,
        Outcome::{Cancelled, Rejected},
        session::report::{Report, Scope},
    },
};
use session::{Drive, egress::Work};

use crate::{
    conn::{event, io::ingress::schedule::Status},
    frame::ErrorCode,
    manifold::{
        self,
        owners::Projection,
        requests,
        server::{
            self, failure,
            lane::Plan,
            rotation::{self, Expired, Failure},
            run, session,
            task::ingress::head,
        },
    },
};

pub(in crate::manifold::server) struct Item<'a, 'scope, 'd, X, L, const ID: u8>
where
    X: Plan<'d, ID>,
    L: rotation::Policy<'d>,
{
    state: &'a mut server::Session<'d, X::App, ID, L, X::Timers, X::Retention>,
    app: pin::Pin<&'a mut X::App>,
    life: &'a mut X::Mode,
    conn: &'a mut scope::Access<'scope, 'd, ID, X::Recv>,
    handle: X::Conn,
    now: clock::Moment<'d>,
}

impl<'a, 'scope, 'd, X, L, const ID: u8> Item<'a, 'scope, 'd, X, L, ID>
where
    X: Plan<'d, ID>,
    X::Recv: stream::Retain<'d>,
    L: rotation::Policy<'d>,
{
    pub(in crate::manifold::server) const fn new(
        state: &'a mut server::Session<'d, X::App, ID, L, X::Timers, X::Retention>,
        app: pin::Pin<&'a mut X::App>,
        life: &'a mut X::Mode,
        conn: &'a mut scope::Access<'scope, 'd, ID, X::Recv>,
        handle: X::Conn,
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

    pub(in crate::manifold::server::task) fn step(&mut self, received: Option<&Handle<'scope>>) {
        if self.conn.view().output().lifecycle.state.is_closing() {
            return;
        }
        if let Err(error) = dispatch::run(self, received) {
            self.life.external(Scope::Connection(self.handle), &error);
            manifold::close_connection_scoped(self.conn, error.code());
        }
    }

    fn rejected(
        &mut self,
        resident: Handle<'scope>,
        owner: Option<Identity>,
        error: event::Rejection,
    ) {
        self.state.requests.account.enter(|entries, mut ledger| {
            let Some(selected) = entries.resolve(owner, false) else {
                failure::unbound(self.life, self.conn, owner);
                return;
            };
            let stream = selected.id().stream_id();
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
                .sender()
                .try_stop(resident, Code::from_u16(code.wire_code()))
            {
                let error: manifold::Error = error.into();
                manifold::close_connection_scoped(self.conn, error.code());
                return;
            }
            Projection::new(self.life, self.handle).reset_bound(self.conn, resident, code);
            run::Book::retire(
                selected,
                &mut ledger,
                self.app.as_mut(),
                Rejected,
                &mut head::bind::<X, ID, _>(
                    &mut self.state.h3,
                    &mut self.state.deadline,
                    &self.state.clock,
                    self.life,
                    self.conn,
                    self.handle,
                    self.now,
                ),
            );
        });
    }

    fn stopped(
        &mut self,
        handle: Handle<'scope>,
        owner: Option<Identity>,
        cancel: Option<event::Cancellation>,
    ) {
        use sark_core::life::exchange::Id;

        let status = Status::new(self.state.h3.h3());
        if owner.is_none() && !status.contains(handle.local()) {
            failure::release(self.conn, handle);
            return;
        }

        let stream = handle.id();
        if status.is_rejected(stream) {
            return;
        }
        let Some(owner) = owner else {
            run::stop_stream::<_, ID, true>(self.conn, handle, stream);
            return;
        };
        let span = Id::new(self.handle, stream);
        let stopped = self.state.requests.account.enter(|entries, mut ledger| {
            let selected = match entries.resolve(Some(owner), false) {
                Some(entry) => entry,
                None => {
                    let eof = match self.conn.registry().try_recv_eof(handle) {
                        Ok(eof) => eof,
                        Err(error) => {
                            let error: manifold::Error = error.into();
                            manifold::close_connection_scoped(self.conn, error.code());
                            return None;
                        }
                    };
                    if eof {
                        if let Err(error) = self.state.h3.ingress().discard(self.conn, stream) {
                            manifold::close_connection_scoped(self.conn, error.code());
                            return None;
                        }
                        failure::release(self.conn, handle);
                        return None;
                    }
                    let fresh = match entries.reserve(owner.id()) {
                        Ok(row) => row,
                        Err(error) => {
                            session::reject_fresh(
                                &mut self.state.h3,
                                self.life,
                                self.conn,
                                self.handle,
                                handle,
                                error,
                            );
                            return None;
                        }
                    };
                    match handle.try_attach(self.conn) {
                        Ok(Attach::Added | Attach::Present) => fresh,
                        Err(error) => {
                            fresh.remove();
                            let error: manifold::Error = error.into();
                            manifold::close_connection_scoped(self.conn, error.code());
                            return None;
                        }
                    }
                }
            };
            let id = selected.id();
            match run::Book::stop::<_, _, true, _>(
                selected,
                (&mut self.state.h3, &mut ledger),
                self.app.as_mut(),
                self.life,
                self.conn,
                (handle, cancel),
                span,
            ) {
                Ok((stop, removed)) => Some((id, stop, removed)),
                Err(error) => {
                    manifold::close_connection_scoped(self.conn, error.code());
                    None
                }
            }
        });
        let Some((id, stop, removed)) = stopped else {
            return;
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
        if Status::new(self.state.h3.h3()).is_held(stream)
            && let Err(error) = self.state.h3.ingress().resume(self.conn, stream)
        {
            manifold::close_connection_scoped(self.conn, error.code());
            return;
        }
        if let Err(code) = self.state.finish(
            self.conn,
            (id, removed),
            self.life,
            span,
            Cancelled,
            self.now,
        ) {
            manifold::close_connection_scoped(self.conn, code);
        }
    }

    pub(in crate::manifold::server) fn drive<E>(&mut self, lifetime: &L, parent: ready::Target<'d>)
    where
        X: Plan<'d, ID, Timers = E>,
        E: control::State<'d, key::Handle<requests::Tag>, Due: Into<control::Due<X::Key>>>,
    {
        use crate::manifold::server::rotation::State;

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
                life.external(Scope::Connection(handle), &error);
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
            Err(code) => {
                manifold::close_connection_scoped(conn, code);
                return;
            }
        }
        if Status::new(state.h3.h3()).has_cancel() {
            self.step(None);
            return;
        }
        match state.egress_work() {
            Some(Work::Flush) => {
                state.flush_h3(life, conn, handle);
                return;
            }
            Some(Work::Resume) => {
                state
                    .requests
                    .account
                    .enter(|entries, _ledger| entries.resume());
                return;
            }
            None => {}
        }
        let input = match run::Entry::drive::<X, L, ID>(
            state,
            router.as_mut(),
            life,
            conn,
            handle,
            now,
            parent,
        ) {
            ControlFlow::Break(()) => return,
            ControlFlow::Continue(input) => input,
        };
        if let Some(id) = input
            && Status::new(state.h3.h3()).is_held(id.stream_id())
            && let Err(error) = state.h3.ingress().resume(conn, id.stream_id())
        {
            manifold::close_connection_scoped(conn, error.code());
            return;
        }
        if Status::new(state.h3.h3()).has_work() {
            self.step(None);
        }
    }
}
