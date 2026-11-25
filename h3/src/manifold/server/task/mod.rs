use dope_quic::conn::id;

use crate::manifold::server::deadline::state::State;
pub(in crate::manifold::server) mod ingress;
pub(super) mod receive;
use std::pin;

use dope_quic::{stream, wire::stream::Id};
use requests::task;
use sark_core::{
    life::{self, exchange},
    manifold::task::app,
};
use sark_http::payload::response::status::Code;

use crate::manifold::{
    self, requests,
    server::{self, failure, rotation},
};

pub(in crate::manifold) enum Output<'d, F> {
    Fixed { id: sark_http::request::Id<'d>, value: F },
    Status(Code),
    Head,
    Body(Option<sark_http::payload::response::dispatch::chunk::Chunk<'d>>),
    Failed,
    Resume,
}

pub(in crate::manifold) fn cancel_task<'d, A, C: Copy, O>(
    task: A::Task,
    pending: u8,
    app: pin::Pin<&mut A>,
    life: &mut O,
    flow: exchange::Id<C, Id>,
) where
    A: app::Runtime<'d>,
    O: life::Mode<C, Id>,
    O::Retention: dope_quic::stream::release::Mode,
{
    let unfinished = match pending {
        task::END => return,
        task::FUTURE => true,
        _ => false,
    };
    app::Runtime::cancel(app, task);
    if unfinished {
        life.observe(life::Event::TaskCancelled(flow));
    }
}

impl<'a, 'scope, 'd, A, O, L, E, B, const ID: u8, const RECONCILE: bool>
    ingress::item::Item<'a, 'scope, 'd, A, O, L, E, B, ID, RECONCILE>
where
    A: app::Runtime<'d, Target = server::Handle<'d, ID>>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
{
    pub(in crate::manifold::server) fn respond(
        mut self,
        id: requests::Id,
        output: Output<'d, A::Fixed>,
    ) {
        let flush = match self.state.requests.response(id) {
            Ok(Some(request)) => request.poll_response(
                &mut self.state.h3,
                &mut self.state.deadline,
                self.app.as_mut(),
                self.life,
                self.conn,
                self.handle,
                self.now,
                output,
            ),
            Ok(None) => return,
            Err(error) => {
                manifold::close_connection_scoped(self.conn, server::request_error_code(error));
                return;
            }
        };
        if flush {
            self.state.flush_h3(self.life, self.conn, self.handle);
        }
    }
}
