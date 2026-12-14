use crate::{
    server::deadline,
    session::{self, serve},
    wire::parsing::Rejection,
};
use core::{pin::Pin, task::Poll};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{base::cell::region, buffer::write::consume::Consume as _, mem::slot};
use sark_core::request;
use sark_core::{life, route};

pub(super) fn install<'env, 'd, const OP: usize, const ADVANCE: bool, D, ID, W, L>(
    app: Pin<&mut D>,
    turn: &mut session::Turn<'_, 'd, D, ID, W, L>,
    life: &mut L,
    input: &mut crate::Cursor<'_, '_>,
    message: serve::Message<conn::Id<'d, ID>, request::Id<'d>>,
    consumed: usize,
    request: <D::Schema as route::Own<'d>>::Ready,
) -> Option<serve::Started>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: super::Task<'env, 'd, ID, W, L, OP>,
    D::Schema: route::Own<'d>,
{
    let started = region::Seed::scope(&mut turn.writer.output.active, |seed, active| {
        app.try_start(
            request,
            message.id,
            message.response,
            serve::Start(active, seed.token().proof()),
        )
        .result
    });
    if let Err(reason) = started {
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
    L::QUIET.then_some(serve::Started(()))
}

pub(super) fn coordinates<'d, K: Copy, H, R, Tail>(
    selected: &serve::Product<K, slot::Product<(), request::Id<'d>, H, R>, Tail>,
) -> serve::Message<K, request::Id<'d>> {
    serve::Message {
        exchange: selected.prefix,
        id: selected.head.prefix,
        response: selected.tag,
    }
}

pub(super) fn parked<'turn, 'env, 'd, 'step, 'a, 'w, const OP: usize, D, ID, W, L>(
    app: Pin<&mut D>,
    input: &mut crate::Cursor<'_, '_>,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    message: serve::Message<conn::Id<'d, ID>, request::Id<'d>>,
    outcome: Result<Poll<<D::Schema as route::Own<'d>>::Ready>, Rejection<'d>>,
    native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
where
    ID: Identity,
    W: Spec + 'd,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: super::Task<'env, 'd, ID, W, L, OP>,
    D::Schema: route::Own<'d>,
{
    let serve::RequestScope { turn, life } = scope;
    let started = match outcome {
        Err(reason) => {
            turn.writer.output.reason = Some(session::reject::<_, _, false>(
                life,
                message.exchange,
                reason,
            ));
            turn.writer.capture = Default::default();
            None
        }
        Ok(Poll::Pending) => return native.idle(turn, true, input, life, None),
        Ok(Poll::Ready(request)) => {
            install::<OP, false, D, ID, W, L>(app, turn, life, input, message, 0, request)
        }
    };
    native.idle(turn, false, input, life, started)
}
