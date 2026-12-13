use crate::{
    server::deadline,
    session::{self, serve},
    wire::{
        self,
        body::Complete,
        parsing::{Reason, Rejection},
    },
};
use core::{ops::ControlFlow, task::Poll};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{
    base::{cell::region, num},
    buffer::write::consume::Consume as _,
    mem::slot,
};
use sark_core::{
    body::{self, admit, credit, flow, ingress},
    life::{self, exchange, sequence},
    route,
};

pub(super) fn poll<
    'd,
    const BUILD: bool,
    R,
    ID,
    B,
    Frame,
    E,
    D,
    W,
    L,
    Work,
    Done,
    S: slot::Shape,
    T: num::raw::Word,
>(
    mut selected: serve::Selected<'_, serve::TaskInput<'d, R, conn::Id<'d, ID>, B, Frame>, S, T>,
    progress: Result<Option<Complete>, E>,
    input: &mut crate::Cursor<'_, '_>,
    scope: &mut session::Scope<'_, '_, 'd, D, ID, W, L>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
) -> Result<ControlFlow<bool, (usize, R::Ready)>, Reason<'d>>
where
    R: route::Own<'d>,
    ID: Identity,
    B: admit::Extent,
    E: From<ingress::Error>,
    wire::Failure: From<E>,
    D: session::Dispatch<'d, ID, W, L>,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>>,
    Work: slot::Path<S, Value = serve::TaskInput<'d, R, conn::Id<'d, ID>, B, Frame>>,
    Done: serve::Finish<'d, R, conn::Id<'d, ID>, S, T>,
{
    use dope::core::BranchError::{First, Second};
    let turn = &mut *scope.turn;
    let life = &mut *scope.life;
    if matches!(progress, Ok(None)) {
        turn.progress.body = deadline::Body::Progress;
        input.consume_max(usize::MAX);
    }
    let mut event = life.body(exchange);
    let slot = selected.get_mut();
    let pushed = credit::Single::borrow(&mut slot.head, |mut loan, mut ledger| {
        let complete = progress.map_err(|error| Rejection::Failed(wire::Failure::from(error)))?;
        let limits = credit::Limits::new(loan.bound(), body::DEFAULT_MAX_REQUEST_CHUNKS);
        match complete {
            Some(_) => {
                let outcome = match <R::Codec as flow::Codec<'d>>::flush(
                    &mut loan,
                    &mut slot.body.0,
                    &mut turn.receive.ranges,
                    &mut ledger,
                    &mut event,
                    limits,
                    (),
                ) {
                    Ok(()) => Ok(()),
                    Err(First(error)) => {
                        return Err(Rejection::Failed(wire::Failure::from(E::from(error))));
                    }
                    Err(Second(error)) => Err(serve::Input::rejected(error)),
                };
                turn.progress.body = deadline::Body::Progress;
                outcome
            }
            None => flow::Ingress::<'d, serve::BodyBuffer<'d, R::Codec>>::push_to(
                &mut slot.body.0,
                &mut loan,
                &mut ledger,
                &mut event,
                limits,
                (),
            )
            .map_err(serve::Input::rejected),
        }?;
        let work = serve::Input::build::<BUILD, _, _, _>(loan, &mut ledger, &mut event)?;
        Ok((complete, work))
    });
    let (complete, work) = match pushed {
        Ok(result) => result,
        Err(reason) => {
            let (_, request, tail) = selected.withdraw().split();
            serve::abandon_task(request, event);
            if let Rejection::Failed(error) = reason {
                exchange.retire(life, life::Outcome::Cancelled);
                drop(tail);
                life.diagnostic(&error);
                return Err(error.reason());
            }
            let reason = session::reject::<_, _, true>(life, exchange, reason);
            drop(tail);
            return Err(reason);
        }
    };
    drop(event);
    let Some(complete) = complete else {
        if work {
            selected.retag::<Work>();
        }
        return Ok(ControlFlow::Break(work));
    };
    life.observe(life::Event::InputFinished(exchange));
    let mut event = life.body(exchange);
    let exact = selected.get_mut().head.body.try_exact(complete.body_len);
    let outcome = region::Seed::scope(&mut (), |seed, ()| {
        let (request, error) = match exact {
            Ok(()) => match selected.try_change::<serve::Body<
                'd,
                R::Codec,
                admit::Finished,
                serve::Credit<'d, R::Codec>,
            >, body::Error, _, _>(seed)
            {
                Ok((request, publish)) => return Done::finish(request, publish, &mut event),
                Err(rejected) => rejected.into_parts(),
            },
            Err(error) => {
                let (_, request, tail) = selected.withdraw().split();
                drop(tail);
                (request, error)
            }
        };
        serve::abandon_task(request, &mut event);
        Err(Rejection::Close(wire::Failure::task_body(error)))
    });
    drop(event);
    match outcome {
        Ok(Poll::Pending) => {
            input.consume_max(complete.consumed);
            turn.writer.capture = Default::default();
            Ok(ControlFlow::Break(true))
        }
        Ok(Poll::Ready(request)) => Ok(ControlFlow::Continue((complete.consumed, request))),
        Err(reason) => {
            let reason = session::reject::<_, _, false>(life, exchange, reason);
            turn.writer.capture = Default::default();
            Err(reason)
        }
    }
}
