use std::ptr;

use o3::buffer::resident;
use sark_core::{
    body::{Policy, credit, receive::raw::Receive},
    decode::{self, exec, request, state},
    manifold::schedule,
};
use sark_http::field::metadata::section::rules;

use crate::{
    conn::{self, event, machine},
    frame::numbers,
    server::{
        self, payload,
        state::exchange::{self, Deferred, Rejected, Routed},
        sync::book::{Delayed, Receiving, phase::{Entry, Phase}},
    },
    stream,
};

type Connection<'d, R> = machine::Connection<
    crate::ServerRole, <R as decode::Decode<'d>>::Plan,
    resident::Shared<'d>, rules::RejectPush, event::Ignore,
>;

/// # Safety
/// Entry and account retain the same charged request through this terminal event.
pub(super) unsafe fn finish<'d, R: decode::Decode<'d>>(
    mut entry: Entry<'_, 'd, R>,
    account: &mut credit::raw::Account,
    conn: &mut Connection<'d, R>,
    stream: stream::Key,
    limits: server::Config,
) where
    Delayed<'d, R>: Deferred<'d, R>,
    R::Prepared: request::Synchronous<'d>,
{
    let place = ptr::NonNull::from(entry.get_mut());
    match unsafe { &mut *place.as_ptr() } {
        Phase::Routed(route) => {
            let route = ptr::NonNull::from(route);
            let (next, result) = <Delayed<'d, R> as Deferred<'d, R>>::try_finish(unsafe { route.as_ptr().read() });
            // The exclusive entry has remained borrowed; restore its same field
            // before any error exit, without changing its key or FIFO position.
            unsafe { route.as_ptr().write(next) };
            if let Err(error) = result {
                let error = match unsafe { close(entry, account, conn) } {
                    Ok(()) => error,
                    Err(error) => error,
                };
                conn.streams().cancel(stream, error.code());
            }
        }
        Phase::Receiving(input) => {
            let input = ptr::NonNull::from(input);
            let vacant = entry.into_uninit();
            let input = unsafe { input.as_ptr().read() };
            match unsafe { try_body::<R>(input, account) } {
                Ok(ready) => {
                    let entry = vacant.insert(Phase::Request(ready));
                    let turn = if conn.output().len() >= limits.max_outbound_bytes {
                        schedule::ControlTurn::blocked(conn::DataBlock::Egress)
                    } else {
                        schedule::ControlTurn::progress(schedule::WorkClass::Control)
                    };
                    turn.apply(entry);
                }
                Err(error) => conn.streams().cancel(stream, error),
            }
        }
        Phase::Request(_) | Phase::Status(_) | Phase::Head(_) | Phase::Body(_) => {}
    }
}

/// # Safety
/// The entry is removed only from the exact account's original table.
pub(super) unsafe fn close<'d, R: decode::Decode<'d>>(
    mut entry: Entry<'_, 'd, R>,
    account: &mut credit::raw::Account,
    conn: &mut Connection<'d, R>,
) -> Result<(), payload::Error>
where
    Delayed<'d, R>: Deferred<'d, R>,
{
    let stream = entry.key();
    let place = ptr::NonNull::from(entry.get_mut());
    match unsafe { &mut *place.as_ptr() } {
        Phase::Routed(route) => {
            let route = ptr::NonNull::from(route);
            let _vacant = entry.into_uninit();
            let route = unsafe { route.as_ptr().read() };
            unsafe { discard_route::<R>(<Delayed<'d, R> as Deferred<'d, R>>::into_route(route), account) }
        }
        Phase::Receiving(input) => {
            let input = ptr::NonNull::from(input);
            let _vacant = entry.into_uninit();
            unsafe { discard_buffered(input.as_ptr().read(), account) }
        }
        Phase::Head(head) => {
            let head = ptr::NonNull::from(head);
            let _vacant = entry.into_uninit();
            conn.streams().headers().discard(stream);
            unsafe { head.as_ptr().drop_in_place() };
            Ok(())
        }
        Phase::Request(_) | Phase::Status(_) | Phase::Body(_) => {
            entry.discard();
            Ok(())
        }
    }
}

/// # Safety
/// Phase and account are the same exclusive charged request selected from Book.
pub(super) unsafe fn try_push<'d, R: decode::Decode<'d>>(
    phase: &mut Phase<'d, R>,
    account: &mut credit::raw::Account,
    data: event::DataPayload<resident::Shared<'d>>,
    limits: server::Config,
) -> Result<
    payload::Push<event::DataPayload<resident::Shared<'d>>>,
    event::DataPayload<resident::Shared<'d>>,
>
where
    Delayed<'d, R>: Deferred<'d, R>,
{
    match phase {
        Phase::Routed(routed) => Ok(account.scope(|mut ledger| {
            let route = unsafe {
                exchange::raw::Route::new(<Delayed<'d, R> as Deferred<'d, R>>::route_mut(routed), &mut ledger)
            };
            route.try_push(credit::Disabled::new(), data, limits)
        })),
        Phase::Receiving(input) => Ok(account.scope(|mut ledger| {
            unsafe {
                exchange::raw::push_buffered(input, &mut ledger, credit::Disabled::new(), data, limits)
            }
        })),
        Phase::Request(_) | Phase::Status(_) | Phase::Head(_) | Phase::Body(_) => Err(data),
    }
}

/// # Safety
/// The route must belong to this account's exclusive table, or be a new,
/// uncharged route admitted here whose initial insertion failed.
pub(super) unsafe fn discard_route<'d, R: decode::Decode<'d>>(
    route: Routed<'d, R>,
    account: &mut credit::raw::Account,
) -> Result<(), payload::Error> {
    account.scope(|mut ledger| {
        // SAFETY: the caller proves this route's original account custody.
        let route = unsafe { exchange::raw::Routed::new(route, &mut ledger) };
        route.discard(credit::Disabled::new())
    })
}

/// # Safety
/// The rejected body must come from this account's selected request, or its
/// fresh head admission before any body credit was charged.
pub(super) unsafe fn discard(
    input: Rejected,
    account: &mut credit::raw::Account,
) -> Result<(), payload::Error> {
    account.scope(|mut ledger| {
        // SAFETY: the caller proves this rejected body's original account.
        let input = unsafe { ledger.bind(input) };
        input.discard(&mut ledger, credit::Disabled::new())
    })
}

/// # Safety
/// The request must come from this account's selected entry or newly admitted
/// head, and all prior body charges must belong to this exact account.
pub(super) unsafe fn try_body<'d, R: decode::Decode<'d>>(
    input: Receiving<'d, R>, account: &mut credit::raw::Account,
) -> Result<state::Ready<'d, R::Prepared>, numbers::ErrorCode>
where R::Prepared: request::Synchronous<'d>,
{
    account.scope(|mut ledger| {
        <<R::Prepared as request::Prepared<'d>>::Family as state::Homogeneous<'d, R::Prepared, exec::Sync>>::fold(input, Finish { ledger: &mut ledger })
    })
}

struct Finish<'a, 'c, O: credit::Origin> { ledger: &'a mut credit::raw::Ledger<'c, O> }

impl<'d, P: request::Synchronous<'d>, O: credit::Origin> exec::Fold<'d, P, exchange::Receiving<'d>, exec::Sync> for Finish<'_, '_, O> {
    type Output = Result<state::Ready<'d, P>, numbers::ErrorCode>;

    fn open<S: state::Slot<'d, P, Kind = exec::Sync>>(self, slot: S, body: <S::Body as Policy>::Receiving<'d, exchange::Data<'d>>) -> Self::Output {
        // SAFETY: try_body consumes this selected request under its issuing account.
        let body = match unsafe { <<S::Body as Policy>::Receiving<'d, exchange::Data<'d>> as Receive<'d, exchange::Data<'d>>>::try_finish(body, self.ledger, &mut credit::Disabled::new()) } {
            Ok(body) => body,
            Err(rejected) => {
                drop(slot);
                return Err(payload::finish_error(<<S::Body as Policy>::Receiving<'d, exchange::Data<'d>> as Receive<'d, exchange::Data<'d>>>::reject(rejected, self.ledger, &mut credit::Disabled::new())));
            }
        };
        Ok(slot.finished::<state::Received<'d>>(body))
    }

    fn finished<S: state::Slot<'d, P, Kind = exec::Sync>>(self, _: S, never: core::convert::Infallible) -> Self::Output { match never {} }
}

/// # Safety
/// The selected request belongs to this account's original runtime.
pub(super) unsafe fn discard_buffered<'d>(
    input: impl state::body::Flow<exchange::Receiving<'d>>, account: &mut credit::raw::Account,
) -> Result<(), payload::Error> {
    account.scope(|mut ledger| {
        // SAFETY: the caller preserves the selected request/account pair.
        unsafe { exchange::raw::Closing::new(input, &mut ledger) }.discard::<exchange::Receiving<'d>, _>(credit::Disabled::new())
    })
}
