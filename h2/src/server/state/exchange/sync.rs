use sark_core::decode::{exec, request, state};

use sark_core::body::Policy;
use crate::server::state::exchange::{Accepted, Buffered, Data, Receiving};

pub(crate) fn receive<'d, P>(
    request: <P::Family as state::Family<'d, P>>::State<Accepted<'d>>,
) -> request::Body<Buffered<'d, P>>
where
    P: request::Synchronous<'d>,
{
    <P::Family as state::Homogeneous<'d, P, exec::Sync>>::fold(request, Take)
}

struct Take;

impl<'d, P> exec::Fold<'d, P, Accepted<'d>, exec::Sync> for Take
where
    P: request::Synchronous<'d>,
{
    type Output = request::Body<Buffered<'d, P>>;

    fn open<S: state::Slot<'d, P, Kind = exec::Sync>>(self, slot: S, body: <S::Body as Policy>::Receiving<'d, Data<'d>>) -> Self::Output {
        request::Body::Open(slot.open::<Receiving<'d>>(body))
    }

    fn finished<S: state::Slot<'d, P, Kind = exec::Sync>>(self, slot: S, body: <S::Body as Policy>::Receiving<'d, Data<'d>>) -> Self::Output {
        request::Body::Finished(slot.open::<Receiving<'d>>(body))
    }
}
