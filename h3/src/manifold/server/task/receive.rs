use std::pin;

use dope::core::driver::schedule::clock;
use dope_quic::{conn::scope, runtime::mux, stream};
use sark_core::{
    deadline::timeline,
    life::{
        self, Mode as _, exchange,
        session::report::{Report, Scope},
    },
};

use crate::{
    conn::io::ingress::schedule,
    manifold::{
        self, requests,
        server::{Session, lane::Plan, rotation, task::ingress::item::Item},
    },
};

pub(in crate::manifold::server) fn accept<'scope, 'd, const FLUSH: bool, X, L, const ID: u8>(
    state: &mut Session<'d, X::App, ID, L, X::Timers, X::Retention>,
    mut app: pin::Pin<&mut X::App>,
    life: &mut X::Mode,
    conn: &mut scope::Access<'scope, 'd, ID, X::Recv>,
    handle: X::Conn,
    note: manifold::Notification<'scope>,
    now: clock::Moment<'d>,
) -> mux::Disposition
where
    L: rotation::Policy<'d>,
    X: Plan<'d, ID>,
    X::Recv: stream::Retain<'d>,
{
    let result = 'receive: {
        if schedule::Status::new(state.h3.h3()).has_work() {
            Item::<X, L, ID>::new(state, app.as_mut(), life, conn, handle, now).step(None);
            break 'receive if conn.view().output().lifecycle.state.is_closing() {
                mux::Disposition::Accept
            } else {
                mux::Disposition::Defer
            };
        }
        let note = match note.bind(&mut state.h3, conn) {
            Ok(note) => note,
            Err(error) => {
                life.diagnostic(&error);
                manifold::close_connection_scoped(conn, error.code());
                break 'receive mux::Disposition::Accept;
            }
        };
        let received = if matches!(note.event, manifold::Event::Readable { .. })
            && let Some(local) = note.handle
            && let Some(ident) = requests::Identity::new(local.local())
            && !schedule::Status::new(state.h3.h3()).is_rejected(local.id())
        {
            if !state.requests.entries.contains(ident) {
                if let Err(rotation::Admission::Draining { .. }) =
                    rotation::State::accepting(&state.rotation)
                {
                    state.reject_fresh(
                        life,
                        conn,
                        handle,
                        local,
                        crate::frame::ErrorCode::RequestRejected,
                    );
                    break 'receive mux::Disposition::Accept;
                }
                let held = match state.requests.entries.reserve(ident) {
                    Ok(held) => held,
                    Err(error) => {
                        life.diagnostic(&error);
                        state.reject_fresh(life, conn, handle, local, error);
                        break 'receive mux::Disposition::Accept;
                    }
                };
                let id = held.id();
                life.observe(life::Event::ExchangeOpened(exchange::Id::new(
                    handle,
                    id.stream_id(),
                )));
                if FLUSH && let Err(error) = conn.sender().try_prepare(local) {
                    life.diagnostic(&error);
                    let error: manifold::Error = error.into();
                    manifold::close_connection_scoped(conn, error.code());
                    break 'receive mux::Disposition::Accept;
                }
                if let Err(error) =
                    state
                        .deadline
                        .stage(id.entry(), timeline::Transition::AwaitingHead, now)
                {
                    life.diagnostic(&error);
                    manifold::close_connection_scoped(conn, crate::frame::ErrorCode::Internal);
                    break 'receive mux::Disposition::Accept;
                }
            }
            if !FLUSH {
                break 'receive mux::Disposition::Defer;
            }
            Some(local)
        } else {
            None
        };
        let report = match note.drive(&mut state.h3, conn, life, handle) {
            Ok(report) => report,
            Err(error) => {
                life.external(Scope::Connection(handle), &error);
                manifold::close_connection_scoped(conn, error.code());
                break 'receive mux::Disposition::Accept;
            }
        };
        if let Some(report) = report {
            state.account(report);
        }
        Item::<X, L, ID>::new(state, app.as_mut(), life, conn, handle, now).step(received.as_ref());
        if conn.view().output().lifecycle.state.is_closing() {
            break 'receive mux::Disposition::Accept;
        }
        if FLUSH {
            state.flush_h3(life, conn, handle);
        }
        mux::Disposition::Accept
    };
    let deadline = &mut state.deadline;
    if let (_, Err(error)) = deadline.staging.flush(&mut deadline.state, now) {
        life.diagnostic(&error);
        manifold::close_connection_scoped(conn, crate::frame::ErrorCode::Internal);
    }
    conn.set_deadline(state.deadline());
    conn.set_ready(state.has_work());
    result
}
