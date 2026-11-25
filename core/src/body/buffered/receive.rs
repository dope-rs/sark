use o3::mem::Rejected;

use crate::body::{self, admit, buffered, credit, ingress, receive};

pub(super) fn try_push<'d, D: receive::Data<'d>, E: credit::Evidence, O: credit::Origin>(
    mut turn: ingress::Turn<'_, '_, E, O>,
    storage: &mut Option<D::Storage>,
    input: D,
    rmax: credit::Limits,
    cmax: credit::Limits,
) -> buffered::Push<D, D::Error> {
    if turn.state().retention() == admit::Retention::Discarded {
        return match turn.try_advance(input.len()) {
            Ok(next) => {
                next.commit();
                buffered::Push::Discarded(input)
            }
            Err(error) => buffered::Push::Rejected { input, error: buffered::Error::Body(error) },
        };
    }
    match try_retain(turn, storage, input, rmax, cmax) {
        Ok(()) => buffered::Push::Accepted,
        Err(rejected) => {
            let (input, error) = rejected.into_parts();
            buffered::Push::Rejected { input, error }
        }
    }
}

pub(super) fn try_retain<'d, D: receive::Data<'d>, E: credit::Evidence, O: credit::Origin>(
    mut turn: ingress::Turn<'_, '_, E, O>,
    storage: &mut Option<D::Storage>,
    data: D,
    rmax: credit::Limits,
    cmax: credit::Limits,
) -> Result<(), Rejected<D, buffered::Error<D::Error>>> {
    let bytes = data.len();
    let chunks = data.count();
    let next = match turn.try_advance(bytes) {
        Ok(next) => next,
        Err(error) => return Err(Rejected::new(data, buffered::Error::Body(error))),
    };
    let amount = credit::Amount::new(bytes, chunks);
    let next = match next.try_reserve(amount, rmax, cmax) {
        Ok(next) => next,
        Err(error) => return Err(Rejected::new(
            data, buffered::Error::Body(body::Error::Credit(error)),
        )),
    };
    if let Err(rejected) = data.try_retain(storage) {
        let (input, error) = rejected.into_parts();
        return Err(Rejected::new(input, buffered::Error::Retain(error)));
    }
    next.commit().commit();
    Ok(())
}
