use std::pin;

use dope::core::driver::schedule::clock;
use dope_quic::{
    conn::{
        scope,
        stream::{BoundEvent, Event},
    },
    runtime::mux,
    stream,
};
use sark_core::life::{
    self, Mode as _, exchange,
    session::report::{Report, Scope},
};
use sark_core::manifold::stream::Boundary;

use crate::{
    conn::io::ingress::schedule,
    manifold::{
        self,
        flow::{Transport, report},
        requests,
        server::{
            Session,
            lane::Plan,
            rotation, run, session,
            task::ingress::{head, item::Item},
        },
    },
};

enum Turn {
    Stop(mux::Disposition),
    Poll(Option<report::Report>),
    Begun,
}

pub(in crate::manifold::server) fn accept<'scope, 'd, const FLUSH: bool, X, L, const ID: u8>(
    state: &mut Session<'d, X::App, ID, L, X::Timers, X::Retention>,
    app: pin::Pin<&mut X::App>,
    life: &mut X::Mode,
    conn: &mut scope::Access<'scope, 'd, ID, X::Recv>,
    handle: X::Conn,
    note: BoundEvent<'scope>,
    now: clock::Moment<'d>,
) -> mux::Disposition
where
    L: rotation::Policy<'d>,
    X: Plan<'d, ID>,
    X::Recv: stream::Retain<'d>,
{
    let result = 'receive: {
        let (owner, received, turn) = if schedule::Status::new(state.h3.h3()).has_work() {
            (None, None, Turn::Poll(None))
        } else {
            let event = note.event();
            let (owner, bound) = match manifold::select(&mut state.h3, conn, event, note.key()) {
                Ok(selected) => selected,
                Err(error) => {
                    life.diagnostic(&error);
                    manifold::close_connection_scoped(conn, error.code());
                    break 'receive mux::Disposition::Accept;
                }
            };
            let mut received = None;
            let h3 = &mut state.h3;
            let rotation = &mut state.rotation;
            let turn = state.requests.account.enter(|entries, mut ledger| {
                let selected = if matches!(event, Event::Readable { .. })
                    && let Some(local) = bound
                    && let Some(ident) = requests::Identity::new(local.local())
                    && !schedule::Status::new(h3.h3()).is_rejected(local.id())
                {
                    let (live, buffers, fresh) = match entries.admit(ident.id(), rotation, now) {
                        Ok(row) => row,
                        Err(error) => {
                            if error != crate::frame::ErrorCode::RequestRejected {
                                life.diagnostic(&error);
                            }
                            session::reject_fresh(h3, life, conn, handle, local, error);
                            return Turn::Stop(mux::Disposition::Accept);
                        }
                    };
                    if live.finished {
                        return Turn::Stop(mux::Disposition::Accept);
                    }
                    if fresh {
                        life.observe(life::Event::ExchangeOpened(exchange::Id::new(
                            handle,
                            local.id(),
                        )));
                        if FLUSH && let Err(error) = conn.sender().try_prepare(local) {
                            life.diagnostic(&error);
                            let error: manifold::Error = error.into();
                            manifold::close_connection_scoped(conn, error.code());
                            return Turn::Stop(mux::Disposition::Accept);
                        }
                    }
                    if !FLUSH {
                        return Turn::Stop(mux::Disposition::Defer);
                    }
                    received = Some(local);
                    Some((live, buffers))
                } else {
                    None
                };
                let mut head = None;
                let mut net = Transport::new(conn, &mut h3.receive_credits, owner, bound);
                let target = selected.as_ref().map(|_row| &mut head);
                let report = match manifold::ingest::<false, _, _, _, _, _>(
                    &mut net, &mut h3.h3, event, life, handle, target,
                ) {
                    Ok(report) => report,
                    Err(error) => {
                        life.external(Scope::Connection(handle), &error);
                        manifold::close_connection_scoped(conn, error.code());
                        return Turn::Stop(mux::Disposition::Accept);
                    }
                };
                if let (Some(row), Some(head)) = (selected, head) {
                    let mut native =
                        head::bind::<X, ID, _>(h3, &state.clock, life, conn, handle, now);
                    let app = app.as_ref().get_ref();
                    run::Book::start(
                        row,
                        Boundary::End,
                        head,
                        app,
                        rotation,
                        &mut ledger,
                        &mut native,
                    );
                    Turn::Begun
                } else {
                    Turn::Poll(report)
                }
            });
            (Some(owner), received, turn)
        };
        match turn {
            Turn::Stop(result) => break 'receive result,
            Turn::Poll(report) => {
                if let Some(report) = report {
                    state.account(report);
                }
                Item::<X, L, ID>::new(state, app, life, conn, handle, now).step(received.as_ref());
            }
            Turn::Begun => {}
        }
        if conn.view().output().lifecycle.state.is_closing() {
            break 'receive mux::Disposition::Accept;
        }
        let Some(owner) = owner else {
            break 'receive mux::Disposition::Defer;
        };
        if FLUSH {
            state.flush_bound(life, conn, handle, owner);
        }
        mux::Disposition::Accept
    };
    state
        .requests
        .account
        .enter(|entries, _ledger| entries.rows.flush(now));
    conn.set_deadline(state.deadline());
    conn.set_ready(state.has_work());
    result
}
