use crate::{session::serve, wire::parsing::Rejection};
use core::task::Poll;
use o3::{
    base::{cell::region, num},
    mem::slot,
};
use sark_core::{
    body::{self, credit, flow},
    decode, route,
};

type Live<'s, 'i, 'd, R> = slot::Occupied<'s, serve::Closed<'d, R>, region::Identity<'i>>;
type Publish<'s, 'i, 'd, R, K, S, T> = slot::Publish<
    's,
    S,
    T,
    region::Identity<'i>,
    serve::Closed<'d, R>,
    serve::TaskFinished<'d, R, K>,
>;
type Part<'d, R> = <<R as route::Own<'d>>::Codec as flow::Codec<'d>>::Part;

pub trait Finish<'d, R: route::Own<'d>, K, S: slot::Shape, T: num::raw::Word> {
    fn finish<'s, 'i>(
        request: Live<'s, 'i, 'd, R>,
        publish: Publish<'s, 'i, 'd, R, K, S, T>,
        event: &mut impl credit::Evidence,
    ) -> Result<Poll<R::Ready>, Rejection<'d>>;
}

impl<'d, R: route::Own<'d, Codec = body::Segmented>, K, S: slot::Shape, T: num::raw::Word>
    Finish<'d, R, K, S, T> for ()
{
    fn finish<'s, 'i>(
        request: Live<'s, 'i, 'd, R>,
        _: Publish<'s, 'i, 'd, R, K, S, T>,
        event: &mut impl credit::Evidence,
    ) -> Result<Poll<R::Ready>, Rejection<'d>> {
        Ok(Poll::Ready(admit::<R>(request.into(), (), event)))
    }
}

impl<'d, R: route::Own<'d>, K, S: slot::Shape, T: num::raw::Word, P> Finish<'d, R, K, S, T> for (P,)
where
    P: slot::Path<S, Value = serve::TaskFinished<'d, R, K>>,
{
    fn finish<'s, 'i>(
        mut request: Live<'s, 'i, 'd, R>,
        publish: Publish<'s, 'i, 'd, R, K, S, T>,
        event: &mut impl credit::Evidence,
    ) -> Result<Poll<R::Ready>, Rejection<'d>> {
        match poll::<R>(request.get_mut(), event) {
            Poll::Pending => {
                publish.insert::<P>(request);
                Ok(Poll::Pending)
            }
            Poll::Ready(part) => complete::<R>(request.into(), part, event),
        }
    }
}

pub(super) fn poll<'d, R: route::Own<'d>>(
    request: &mut serve::Closed<'d, R>,
    event: &mut impl credit::Evidence,
) -> Poll<Result<Part<'d, R>, Rejection<'d>>> {
    credit::Single::borrow(request, |loan, mut ledger| {
        flow::Codec::step_closed(loan, &mut ledger, event, body::DEFAULT_BUILD_STEP_BUDGET)
            .map_err(|error| Rejection::Decode(flow::Failure::reject(&error)))
    })
}

fn admit<'d, R: route::Own<'d>>(
    request: slot::Occupied<'_, serve::Closed<'d, R>>,
    part: Part<'d, R>,
    event: &mut impl credit::Evidence,
) -> R::Ready {
    let amount = body::Release::amount(&*request);
    let ready = decode::State::finish::<R, _, _>(request, part);
    credit::Mutation::BuildReady.record(event);
    amount.released(event, credit::Disposition::Admitted);
    ready
}

pub(super) fn complete<'d, R: route::Own<'d>>(
    request: slot::Occupied<'_, serve::Closed<'d, R>>,
    part: Result<Part<'d, R>, Rejection<'d>>,
    event: &mut impl credit::Evidence,
) -> Result<Poll<R::Ready>, Rejection<'d>> {
    match part {
        Ok(part) => Ok(Poll::Ready(admit::<R>(request, part, event))),
        Err(reason) => {
            serve::abandon_task(request, event);
            Err(reason)
        }
    }
}

pub(super) fn buffered<'d, R: route::Own<'d>, K: Copy>(
    selected: slot::Occupied<'_, serve::TaskBuffered<'d, R, K>>,
    part: Result<Part<'d, R>, <R::Codec as flow::Codec<'d>>::Error>,
) -> Result<Poll<R::Ready>, Rejection<'d>> {
    let part = part.map_err(|error| Rejection::Decode(flow::Failure::reject(&error)))?;
    let (_, request, _) = selected.split();
    Ok(Poll::Ready(decode::State::finish::<R, _, _>(request, part)))
}
