use crate::{
    session::{self, Empty},
    wire::response::Context,
};
use core::{ops::ControlFlow, pin::Pin};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use sark_core::{
    life::{self, exchange, sequence},
    manifold::Content,
    route,
};
use sark_http::request;

/// # Safety
/// State, input, and native are the issuing owners of this selected request.
pub(super) unsafe fn install<
    'env,
    'd,
    'out,
    'a,
    'w,
    const OP: usize,
    const ADVANCE: bool,
    D,
    ID,
    W,
    L,
    Source,
>(
    app: Pin<&mut D>,
    state: *mut D::Request,
    turn: &mut session::raw::Turn<'_, 'd, D::Activity, L::Session, D::Switch, L::Response>,
    input: &mut crate::Cursor<'_, '_>,
    life: &mut L,
    source: Source,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    id: request::Id<'d>,
    response: Context,
    consumed: usize,
    request: <D::Schema as route::Own<'d>>::Ready,
    native: Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
) -> ControlFlow<
    session::Completion,
    Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, D::Frame>, L::TransportTag, D::Mode>,
>
where
    'd: 'a + 'w,
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    D: super::Task<'env, 'd, ID, W, L, OP>,
    D::Schema: route::Own<'d>,
{
    if let Err(reason) = app.try_start(request, id, response, &mut turn.writer.output.active) {
        exchange.retire(life, life::Outcome::Rejected);
        turn.writer.capture = Default::default();
        turn.writer.output.reason = Some(reason);
        drop(source);
        return ControlFlow::Break(unsafe {
            turn.idle(state, input, native, life, exchange.connection())
        });
    }
    life.observe(life::Event::TaskAdmitted(exchange));
    if ADVANCE {
        input.consume_max(consumed);
        turn.receive.ranges.clear();
    }
    turn.writer.connection = turn.writer.connection.join(response.connection());
    turn.writer.capture = Default::default();
    drop(source);
    ControlFlow::Break(unsafe { turn.idle(state, input, native, life, exchange.connection()) })
}

/// # Safety
/// The selected request's exchange, prefix and response still belong to this tagged input.
pub(super) unsafe fn coordinates<'d, Tag, K: Copy, A, H, R, G, F>(
    selected: *const session::raw::Product<Tag, K, A, H, R, request::Id<'d>, G, F>,
) -> (exchange::Id<K, u64>, request::Id<'d>, Context) {
    unsafe {
        (
            (*selected).exchange,
            (*selected).request.prefix,
            (*selected).response,
        )
    }
}
