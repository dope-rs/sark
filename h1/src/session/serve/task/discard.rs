use crate::session::serve::task::ready;
use crate::{
    server::deadline,
    session::{self, serve},
    wire::{self, body::Complete},
};
use core::pin::Pin;
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{
    base::{cell::region, num},
    mem::slot,
};
use sark_core::{
    body::{self, admit, credit},
    life, route,
};

pub(super) fn finish<
    'turn,
    'env,
    'd,
    'step,
    'a,
    'w,
    const OP: usize,
    D,
    ID,
    W,
    L,
    B,
    Frame,
    S: slot::Shape,
    T: num::raw::Word,
>(
    app: Pin<&mut D>,
    mut selected: serve::DiscardInput<'_, 'd, D::Schema, conn::Id<'d, ID>, B, Frame, S, T>,
    scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
    input: &mut crate::Cursor<'_, '_>,
    complete: Complete,
    native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>>
where
    ID: Identity,
    W: Spec + 'd,
    B: admit::Extent,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    D: super::Task<'env, 'd, ID, W, L, OP>,
    D::Schema: route::Own<'d, Codec = ()>,
{
    let serve::RequestScope { turn, life } = scope;
    let message = ready::coordinates(selected.get_mut());
    life.observe(life::Event::InputFinished(message.exchange));
    let mut event = life.body(message.exchange);
    let closed = match selected.get_mut().head.body.try_exact(complete.body_len) {
        Ok(()) => region::Seed::scope(&mut (), |seed, ()| {
            selected
                .try_change::<serve::Body<'d, (), admit::Finished, ()>, body::Error, _, _>(seed)
                .map(|(request, _publish)| request.into())
                .map_err(|rejected| rejected.into_parts())
        }),
        Err(error) => {
            let (_, open, tail) = selected.withdraw().split();
            drop(tail);
            Err((open, error))
        }
    };
    let request: slot::Occupied<'_, serve::Closed<'d, D::Schema>> = match closed {
        Ok(request) => request,
        Err((open, error)) => {
            let reason = wire::Failure::task_body(error);
            let (_, fields, body) = open.split();
            drop(body);
            drop(fields);
            drop(event);
            message.exchange.retire(life, life::Outcome::Rejected);
            turn.writer.capture = Default::default();
            turn.writer.output.reason = Some(reason);
            return native.idle(turn, None, input, life, None);
        }
    };
    let (_, id, fields, owner) = request.parts();
    let request = <D::Schema as route::Own<'d>>::finish(fields, owner, (), id);
    credit::Mutation::BuildReady.record(&mut event);
    drop(event);
    let started = ready::install::<OP, true, D, ID, W, L>(
        app,
        turn,
        life,
        input,
        message,
        complete.consumed,
        request,
    );
    native.idle(turn, None, input, life, started)
}
