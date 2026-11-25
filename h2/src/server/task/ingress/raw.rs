use sark_core::{
    body::credit,
    decode::{request, state},
};

use crate::{
    conn::Error,
    server::{
        state::exchange,
        task::{
            ingress::{
                Buffered, Data, Occupied, Receiving,
                entry::Entry,
                errors,
            },
        },
    },
    stream::Key,
};

/// Admits the selected Book's buffered request without erasing its source contract.
/// # Safety
/// `request` must have remained in this Data owner's Book since credit acquisition.
pub(in crate::server::task) unsafe fn try_buffer<'d, P, F, B, E>(
    data: Data<'_, 'd, P, F, B>,
    stream: Key,
    request: Buffered<'d, P>,
    evidence: E,
) -> Result<(), Error>
where
    P: request::Prepared<'d>,
    F: state::body::Flow<exchange::Accepted<'d>>,
    E: credit::Evidence,
{
    let vacant = match data.entries.try_vacant(stream) {
        Ok(vacant) => vacant,
        Err(error) => {
            let release = data.credit.scope(|mut ledger| {
                // SAFETY: the caller retains this request in its exact Book.
                unsafe { exchange::raw::Closing::new(request, &mut ledger) }
                    .discard::<Receiving<'d>, _>(evidence)
            });
            return Err(errors::reject(error, release));
        }
    };
    vacant.insert(Entry::Buffered(request));
    Ok(())
}

// The caller has matched this exact initialized field, whose siblings have no Drop.
pub(super) unsafe fn take_field<'a, 'd, P, F, B, Q, T>(
    occupied: Occupied<'a, 'd, P, F, B, Q>,
    field: std::ptr::NonNull<T>,
) -> (
    super::Vacancy<'a, 'd, P, F, B, Q>,
    o3::mem::slot::Occupied<'a, T>,
)
where
    P: request::Prepared<'d>,
    F: state::body::Flow<exchange::Accepted<'d>>,
{
    let vacant = occupied.into_uninit();
    let value = unsafe {
        o3::mem::slot::Vacant::new(
            &mut *field.as_ptr().cast::<std::mem::MaybeUninit<T>>(),
        ).assume_init()
    };
    (vacant, value)
}

// The exclusive incoming slot remains loaned throughout this consuming transition.
pub(super) unsafe fn finish_route<'d, R: sark_core::decode::Decode<'d>>(
    state: &mut exchange::Routed<'d, R>,
) -> Result<(), crate::server::payload::Error> {
    use exchange::Deferred;
    let pointer = std::ptr::from_mut(state);
    let (state, result) = <exchange::Routed<'d, R> as Deferred<'d, R>>::try_finish(
        unsafe { pointer.read() },
    );
    unsafe { pointer.write(state) };
    result
}
