use dope_quic::{conn::id, stream, wire::stream::Id};
use sark_core::{life, manifold::stream::Boundary};
use sark_http::field::metadata::{
    block,
    section::{
        self,
        state::{RetainedHead, Selected},
    },
};

use crate::{
    frame,
    manifold::{
        self, requests,
        server::{
            self,
            deadline::state::State,
            failure, rotation,
            task::ingress::{
                head::{self, Head, Outcome},
                item::Item,
            },
        },
    },
};

pub(super) fn accept<'a, 'scope, 'd, R, O, L, E, B, const ID: u8>(
    item: Item<'a, 'scope, 'd, R, O, L, E, B, ID>,
    id: requests::Id,
    boundary: Boundary,
    head: RetainedHead<<R::Plan as section::Policy>::Block, Selected<R::Plan>, block::Plan>,
) where
    R: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Recv,
{
    let Item {
        state,
        app,
        life,
        conn,
        handle,
        now,
    } = item;
    let app = app.into_ref().get_ref();
    let limit = state.requests.limits().max_request_body_bytes;
    let mut reserved = 'selected: {
        if let Ok(entry) = state.requests.entries.entry(id) {
            match entry.reserve() {
                Ok(reserved) => break 'selected reserved,
                Err(manifold::Phase::Stopped) => {
                    if matches!(boundary, Boundary::End) {
                        head::finish(state, app, life, conn, handle, id, now);
                    }
                    return;
                }
                Err(_) => {}
            }
        }
        manifold::close_connection_scoped(conn, frame::ErrorCode::Internal);
        return;
    };
    if let Err(rotation::Admission::Draining { .. }) =
        rotation::State::admit(&mut state.rotation, id.stream_id())
    {
        state.reject(
            life,
            conn,
            handle,
            id,
            frame::ErrorCode::RequestRejected,
            now,
        );
        return;
    }
    reserved.admit(head.control().method());
    let native = Head {
        h3: &mut state.h3,
        deadline: &mut state.deadline,
        life,
        conn,
        handle,
        now,
    };
    let segments = state.requests.segments.get();
    let outcome = state.requests.body_credit.scope(|mut ledger| {
        let (root, input) = requests::entries::live::Input::reserved(reserved, &ledger);
        R::h3_begin(
            app,
            head,
            root,
            input,
            &mut ledger,
            segments,
            native,
            limit,
            boundary,
        )
    });
    match outcome {
        Outcome::Done => {}
        Outcome::Reject(code) => state.reject(life, conn, handle, id, code, now),
        Outcome::Close(code) => manifold::close_connection_scoped(conn, code),
    }
}
