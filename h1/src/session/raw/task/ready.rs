use crate::{server::deadline, session};
use core::pin::Pin;
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use sark_core::{life, route};
use sark_http::request;

pub(super) fn install<'env, 'd, const OP: usize, const ADVANCE: bool, D, ID, W, L>(
    app: Pin<&mut D>,
    turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
    life: &mut L,
    input: &mut crate::Cursor<'_, '_>,
    message: session::raw::Message<conn::Id<'d, ID>, request::Id<'d>>,
    consumed: usize,
    request: <D::Schema as route::Own<'d>>::Ready,
) -> Option<session::raw::Started>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: super::Task<'env, 'd, ID, W, L, OP>,
    D::Schema: route::Own<'d>,
{
    if let Err(reason) = app.try_start(
        request,
        message.id,
        message.response,
        &mut turn.writer.output.active,
    ) {
        message.exchange.retire(life, life::Outcome::Rejected);
        turn.writer.capture = Default::default();
        turn.writer.output.reason = Some(reason);
        return None;
    }
    life.observe(life::Event::TaskAdmitted(message.exchange));
    if ADVANCE {
        input.consume_max(consumed);
    }
    turn.writer.connection = turn.writer.connection.join(message.response.connection());
    turn.writer.capture = Default::default();
    L::QUIET.then_some(session::raw::Started(()))
}

/// # Safety
/// The selected request's exchange, prefix and response still belong to this tagged input.
pub(super) unsafe fn coordinates<'d, Tag, K: Copy, A, H, R, G, F>(
    selected: *const session::raw::Product<Tag, K, A, H, R, request::Id<'d>, G, F>,
) -> session::raw::Message<K, request::Id<'d>> {
    unsafe {
        session::raw::Message {
            exchange: (*selected).exchange,
            id: (*selected).request.prefix,
            response: (*selected).response,
        }
    }
}
