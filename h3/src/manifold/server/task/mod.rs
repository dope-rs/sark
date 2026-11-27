use dope_quic::conn::id;

use crate::manifold::server::deadline::state::State;
pub(in crate::manifold::server) mod ingress;
pub(super) mod receive;
use std::pin;

use dope_quic::{stream, wire::stream::Id};
use requests::task;
use sark_core::life::{self, exchange};
use sark_http::payload::response::dispatch::chunk::Chunk;

use crate::manifold::{
    self, requests,
    server::{self, failure, rotation},
};

#[doc(hidden)]
pub fn respond_fixed<'scope, 'd, D, V, F, A, O, L, E, B, const ID: u8>(
    mut native: dope_quic::runtime::mux::app::Connection<
        'scope,
        'd,
        server::Session<'d, A, ID, L, E, O::Retention>,
        ID,
        B,
        id::Driver<'d>,
    >,
    life: &mut O,
    target: server::Handle<'d, ID>,
    now: dope::core::driver::schedule::clock::Moment<'d>,
    request: sark_http::request::Id<'d>,
    value: Result<V, F>,
) where
    A: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
    V: sark_http::payload::response::dispatch::Response<
            'd,
            'd,
            D,
            Stream = sark_http::payload::response::dispatch::Never,
        >,
    F: Into<sark_core::route::Reject>,
{
    let (handle, state, conn) = native.split();
    let flush = match state.requests.response(target.request()) {
        Ok(Some(reply)) => reply.respond_fixed::<D, V, F, _, _, _, true>(
            &mut state.h3,
            &mut state.deadline,
            life,
            conn,
            handle,
            now,
            request,
            value,
        ),
        Ok(None) => {
            drop(value);
            false
        }
        Err(error) => {
            manifold::close_connection_scoped(conn, server::request_error_code(error));
            drop(value);
            false
        }
    };
    if flush {
        state.flush_h3(life, conn, handle);
    }
    let active = state.has_work();
    let due = state.deadline();
    let mut application = conn.application();
    application.set_ready(active);
    application.sync(due);
}

pub(in crate::manifold) fn cancel_task<'d, A, C: Copy, O, const ID: u8>(
    task: A::Task,
    pending: task::Pending,
    app: pin::Pin<&mut A>,
    life: &mut O,
    flow: exchange::Id<C, Id>,
) where
    A: server::Application<'d, ID>,
    O: life::Mode<C, Id>,
    O::Retention: dope_quic::stream::release::Mode,
{
    let unfinished = match pending {
        task::Pending::End => return,
        task::Pending::Future => true,
        _ => false,
    };
    server::Application::cancel(app, task);
    if unfinished {
        life.observe(life::Event::TaskCancelled(flow));
    }
}

#[doc(hidden)]
pub fn respond_head<'scope, 'd, A, O, L, E, B, const ID: u8>(
    native: dope_quic::runtime::mux::app::Connection<
        'scope,
        'd,
        server::Session<'d, A, ID, L, E, O::Retention>,
        ID,
        B,
        id::Driver<'d>,
    >,
    app: pin::Pin<&mut A>,
    life: &mut O,
    target: server::Handle<'d, ID>,
    now: dope::core::driver::schedule::clock::Moment<'d>,
) where
    A: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
{
    respond_stream::<A, O, L, E, B, ID, true, false, false, 0>(native, app, life, target, now, []);
}

#[doc(hidden)]
pub fn respond_end<'scope, 'd, A, O, L, E, B, const ID: u8>(
    native: dope_quic::runtime::mux::app::Connection<
        'scope,
        'd,
        server::Session<'d, A, ID, L, E, O::Retention>,
        ID,
        B,
        id::Driver<'d>,
    >,
    app: pin::Pin<&mut A>,
    life: &mut O,
    target: server::Handle<'d, ID>,
    now: dope::core::driver::schedule::clock::Moment<'d>,
) where
    A: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
{
    respond_stream::<A, O, L, E, B, ID, false, true, false, 0>(native, app, life, target, now, []);
}

#[doc(hidden)]
pub fn respond_chunk<'scope, 'd, A, O, L, E, B, const ID: u8>(
    native: dope_quic::runtime::mux::app::Connection<
        'scope,
        'd,
        server::Session<'d, A, ID, L, E, O::Retention>,
        ID,
        B,
        id::Driver<'d>,
    >,
    app: pin::Pin<&mut A>,
    life: &mut O,
    target: server::Handle<'d, ID>,
    now: dope::core::driver::schedule::clock::Moment<'d>,
    output: Chunk<'d>,
) where
    A: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
{
    respond_stream::<A, O, L, E, B, ID, false, false, false, 1>(
        native,
        app,
        life,
        target,
        now,
        [output],
    );
}

#[doc(hidden)]
pub fn respond_failed<'scope, 'd, A, O, L, E, B, const ID: u8>(
    native: dope_quic::runtime::mux::app::Connection<
        'scope,
        'd,
        server::Session<'d, A, ID, L, E, O::Retention>,
        ID,
        B,
        id::Driver<'d>,
    >,
    app: pin::Pin<&mut A>,
    life: &mut O,
    target: server::Handle<'d, ID>,
    now: dope::core::driver::schedule::clock::Moment<'d>,
) where
    A: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
{
    respond_stream::<A, O, L, E, B, ID, false, false, true, 0>(native, app, life, target, now, []);
}

fn respond_stream<
    'scope,
    'd,
    A,
    O,
    L,
    E,
    B,
    const ID: u8,
    const HEAD: bool,
    const END: bool,
    const FAILED: bool,
    const N: usize,
>(
    mut native: dope_quic::runtime::mux::app::Connection<
        'scope,
        'd,
        server::Session<'d, A, ID, L, E, O::Retention>,
        ID,
        B,
        id::Driver<'d>,
    >,
    mut app: pin::Pin<&mut A>,
    life: &mut O,
    target: server::Handle<'d, ID>,
    now: dope::core::driver::schedule::clock::Moment<'d>,
    output: [Chunk<'d>; N],
) where
    A: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
{
    let (handle, state, conn) = native.split();
    let flush = match state.requests.response(target.request()) {
        Ok(Some(request)) => request.poll_response::<HEAD, END, FAILED, N, _, _, _, true>(
            &mut state.h3,
            &mut state.deadline,
            app.as_mut(),
            life,
            conn,
            handle,
            now,
            output,
        ),
        Ok(None) => {
            drop(output);
            false
        }
        Err(error) => {
            manifold::close_connection_scoped(conn, server::request_error_code(error));
            drop(output);
            false
        }
    };
    if flush {
        state.flush_h3(life, conn, handle);
    }
    let active = state.has_work();
    let due = state.deadline();
    let mut application = conn.application();
    application.set_ready(active);
    application.sync(due);
}
