use std::pin;

use conn::scope;
use dope::core::driver::schedule::clock;
use dope_quic::{
    conn,
    conn::{id, stream::resident},
    runtime::mux,
    stream::{self, release},
    wire::stream::Id,
};
use sark_core::{
    deadline::timeline,
    life::{self, exchange},
};

use crate::{
    conn::io::ingress::schedule,
    manifold::{
        self, requests,
        server::{
            self, Session, deadline::state::State, failure, rotation, task::ingress::item::Item,
        },
    },
};

pub(in crate::manifold::server) fn accept<
    'scope,
    'd,
    const FLUSH: bool,
    R,
    O,
    L,
    E,
    const ID: u8,
    B,
>(
    state: &mut Session<'d, R, ID, L, E, O::Retention>,
    mut app: pin::Pin<&mut R>,
    life: &mut O,
    conn: &mut scope::Access<'scope, 'd, ID, B>,
    handle: id::Handle<id::Driver<'d>, ID>,
    note: manifold::Notification<'scope>,
    now: clock::Moment<'d>,
) -> mux::Disposition
where
    L: rotation::Policy<'d>,
    E: State<'d>,
    R: server::raw::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: release::Mode,
    B: stream::Retain<'d>,
{
    let result = 'receive: {
        if schedule::Status::new(state.h3.h3()).has_work() {
            Item::new(state, app.as_mut(), life, conn, handle, now).step(None);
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
            && !schedule::Status::new(state.h3.h3()).rejected(local.id())
        {
            let slot = match local.try_slot(conn) {
                Ok(Some(slot)) => slot,
                Ok(None) => {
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
                            state.reject_new(life, conn, handle, local, error);
                            break 'receive mux::Disposition::Accept;
                        }
                    };
                    let id = held.id();
                    let slot = id.slot();
                    match local.try_bind(conn, slot) {
                        Ok(resident::Bind::Added | resident::Bind::Present) => {}
                        Err(fault) => {
                            life.diagnostic(&fault);
                            held.discard();
                            let error: manifold::Error = fault.into();
                            manifold::close_connection_scoped(conn, error.code());
                            break 'receive mux::Disposition::Accept;
                        }
                    }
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
                    if let Err(error) = E::transition(
                        &mut state.deadline,
                        id,
                        timeline::Transition::AwaitingHead,
                        now,
                    ) {
                        life.diagnostic(&error);
                        manifold::close_connection_scoped(conn, error.code());
                        break 'receive mux::Disposition::Accept;
                    }
                    slot
                }
                Err(stale) => {
                    life.diagnostic(&stale);
                    let error: manifold::Error = stale.into();
                    manifold::close_connection_scoped(conn, error.code());
                    break 'receive mux::Disposition::Accept;
                }
            };
            if !FLUSH {
                break 'receive mux::Disposition::Defer;
            }
            Some((local, slot))
        } else {
            None
        };
        let report = match note.drive(&mut state.h3, conn, life, handle) {
            Ok(report) => report,
            Err(error) => {
                life.failure(failure::Event::Connection {
                    conn: handle,
                    error: &error,
                });
                manifold::close_connection_scoped(conn, error.code());
                break 'receive mux::Disposition::Accept;
            }
        };
        if let Some(report) = report {
            state.account(report);
        }
        Item::new(state, app.as_mut(), life, conn, handle, now).step(received.as_ref());
        if conn.view().output().lifecycle.state.is_closing() {
            break 'receive mux::Disposition::Accept;
        }
        if FLUSH {
            state.flush_h3(life, conn, handle);
        }
        mux::Disposition::Accept
    };
    conn.set_deadline(state.deadline());
    conn.set_ready(state.has_work());
    result
}
