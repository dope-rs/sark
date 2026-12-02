use book::input;
use dope_quic::{conn::id, stream, wire::stream::Id};
use o3::buffer::segments;
use requests::book;
use sark_core::{
    deadline::timeline,
    life::{self, exchange},
    manifold::stream::Boundary,
};
use std::convert::Infallible;

use crate::{
    frame,
    manifold::{
        self, Phase, requests,
        server::{
            self, deadline, deadline::state::State, failure, rotation, task::ingress::item::Item,
        },
    },
};

pub(in crate::manifold::server) fn push<'d, A, L, E, const ID: u8, O, R>(
    item: Item<'_, '_, 'd, A, O, L, E, R, ID>,
    id: requests::Id,
    data: Option<segments::raw::Data<'d, (), Infallible>>,
    boundary: Boundary,
) where
    A: server::Application<'d, ID>,
    L: rotation::Policy<'d>,
    E: State<'d>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    R: stream::Retain<'d>,
{
    let Item {
        state,
        app,
        life,
        conn: quic,
        handle,
        now,
    } = item;
    let app = app.into_ref().get_ref();
    let bytes = data.as_ref().map_or(0, |data| data.len().get());
    let progress = bytes != 0;
    let span = exchange::Id::new(handle, id.stream_id());
    let native = server::Head {
        h3: &mut state.h3,
        deadline: &mut state.deadline,
        life,
        conn: quic,
        handle,
        now,
    };
    let (released, done) = match state.requests.push(id, data, boundary, native) {
        input::Push::Consumed => (
            state.h3.ingress().consumed(quic, id.stream_id(), bytes),
            boundary,
        ),
        // NeedInput resumes this stream after its builder has driven the admitted DATA.
        input::Push::Building => (
            state.h3.ingress().release(quic, id.stream_id(), bytes),
            Boundary::More,
        ),
        input::Push::Queued => (Ok(()), Boundary::More),
        input::Push::Handled => return,
        input::Push::Inactive {
            phase: Phase::Stopped,
            ..
        } => {
            if let Err(error) = state.h3.ingress().consumed(quic, id.stream_id(), bytes) {
                manifold::close_connection_scoped(quic, error.code());
                return;
            }
            if matches!(boundary, Boundary::End) {
                state.finish_input(app, life, quic, handle, id, now);
            }
            return;
        }
        input::Push::Inactive {
            phase: Phase::Reserved,
            ..
        } => {
            state.reject(life, quic, handle, id, frame::ErrorCode::Message, now);
            return;
        }
        input::Push::Inactive { .. } => {
            manifold::close_connection_scoped(quic, frame::ErrorCode::Internal);
            return;
        }
        input::Push::Rejected(error) => {
            manifold::close_connection_scoped(quic, server::request_error_code(error));
            return;
        }
        input::Push::Failed(error) => {
            let code = server::request_error_code(error);
            state.reject(life, quic, handle, id, code, now);
            return;
        }
    };
    if let Err(error) = released {
        manifold::close_connection_scoped(quic, error.code());
        return;
    }
    match boundary {
        Boundary::More => {
            if progress
                && let Err(error) = E::transition(
                    &mut state.deadline,
                    id,
                    timeline::Transition::BodyProgress,
                    now,
                )
            {
                manifold::close_connection_scoped(quic, deadline::code(error));
            }
            return;
        }
        Boundary::End => {}
    }
    if let Err(error) = E::transition(
        &mut state.deadline,
        id,
        timeline::Transition::InputFinished,
        now,
    ) {
        manifold::close_connection_scoped(quic, deadline::code(error));
        return;
    }
    if matches!(done, Boundary::End) {
        state.finish_input(app, life, quic, handle, id, now);
    } else {
        life.observe(life::Event::InputFinished(span));
    }
}
