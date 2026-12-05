use core::{fmt::Debug, mem::MaybeUninit, ops::ControlFlow, ptr};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{buffer::hold, mem::slot};
use sark_core::{
    body::{self, admit, flow},
    life::{self, exchange, sequence},
    route,
};
use sark_http::{h1::field, payload::fixed, request};

use crate::{
    server::deadline,
    session,
    wire::{self, InputError, body::Payload, response::Context},
};

pub(super) fn reject_decode<const HEAD: bool, const POLLED: bool, C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
    backing: impl Sized,
    error: &impl Debug,
    reason: &mut Option<fixed::Body<'_>>,
) {
    if POLLED {
        drop(backing);
    }
    if HEAD {
        life.reject(exchange);
    } else {
        exchange.retire(life, life::Outcome::Rejected);
    }
    life.diagnostic(error);
    *reason = Some(wire::Failure::Route(route::Reject::Unavailable).body());
}

/// # Safety
/// Source and body were issued from this preserved cursor and disjoint route storage.
/// The receive ranges may still be lent. Use the writer independently until decode consumes them.
pub(super) unsafe fn dispatch<
    'env,
    'd,
    'input,
    'cursor: 'input,
    'fresh: 'input,
    'out,
    'a,
    'w,
    const FRESH: bool,
    const POLLED: bool,
    const REPEAT: bool,
    const Q: usize,
    const FAMILY: usize,
    const CONNECT: bool,
    const OP: usize,
    D,
    R,
    ID,
    W,
    L,
    Zip,
    P,
    O,
>(
    origin: O,
    end: field::End,
    layout: request::Layout,
    params: R::RawParams,
    fields: R::RawHeaders,
    received: Payload<'_, '_, 'd, R::Body>,
    scan: <R::Body as flow::raw::Buffer<'d>>::Scan,
    start: usize,
    consumed: usize,
    maximum: usize,
    state: *mut D::Request,
    turn_ptr: *mut super::Turn<'_, 'd, D, ID, W, L>,
    life: &mut L,
    id: conn::Id<'d, ID>,
    exchange: exchange::Id<conn::Id<'d, ID>, u64>,
    response: Context,
    app: &'env D::State,
    date: D::Date<'_>,
    gzip: Zip,
    reserve: P,
    quota: [&mut u32; Q],
    mut native: super::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
) -> ControlFlow<session::Completion, super::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
where
    'd: 'a + 'w,
    L: deadline::Mode<'d, ID, TransportTag: 'd>,
    ID: Identity,
    W: Spec + 'd,
    D: session::raw::Head<'env, 'd, ID, W, L, OP, Schema = R, Storage = <R as route::Schema>::Head>,
    R: route::Schema,
    P: session::raw::Reserve<'d, Q>,
    O: session::raw::ReadHead<'input, 'cursor, 'fresh, FRESH, R, D::Storage, D::Line>,
    D: super::Execute<
            'env,
            'd,
            POLLED,
            REPEAT,
            Q,
            FAMILY,
            CONNECT,
            OP,
            ID,
            W,
            L,
            <R::Body as flow::raw::Codec<'d>>::Output<(), ()>,
            Zip,
            P::Permit,
        >,
    for<'frame> D: super::Execute<
            'env,
            'd,
            POLLED,
            REPEAT,
            Q,
            FAMILY,
            CONNECT,
            OP,
            ID,
            W,
            L,
            <R::Body as flow::raw::Buffer<'d>>::Ready<'frame>,
            Zip,
            P::Permit,
        >,
    for<'frame, 'ranges> D: super::Execute<
            'env,
            'd,
            POLLED,
            REPEAT,
            Q,
            FAMILY,
            CONNECT,
            OP,
            ID,
            W,
            L,
            <R::Body as flow::raw::Buffer<'d>>::Ranged<'frame, 'ranges, u32>,
            Zip,
            P::Permit,
        >,
{
    let (input, source) = origin.into_parts();
    let cursor = ptr::from_mut(&mut *input);
    let view = unsafe { &*cursor }.view();
    let mut storage = MaybeUninit::uninit();
    let source = slot::raw::Vacant::new(&mut storage).insert('completed: {
        let rejected =
            match unsafe { O::complete(source, view, end.wire_len(), layout, params, fields) } {
                Ok(head) => break 'completed head,
                Err(rejected) => rejected,
            };
        let (owner, error) = rejected.into_parts();
        drop(received);
        return ControlFlow::Break(unsafe {
            (*turn_ptr).reject(
                state,
                input,
                life,
                id,
                exchange,
                owner,
                error.into(),
                native,
            )
        });
    });
    let writer = unsafe { &mut (*turn_ptr).writer };
    let denied = 'value: {
        let intake = <R::Body as flow::raw::Buffer<'d>>::INTAKE;
        let (len, bytes, discard) = match received.length() {
            admit::Length::Known(len) => {
                let bytes = if intake.retention() == admit::Retention::Retained {
                    match view.try_get(start..consumed) {
                        Ok(bytes) => bytes.as_slice(),
                        Err(error) => {
                            drop(received);
                            break 'value wire::Failure::Input(InputError::Range(error)).into();
                        }
                    }
                } else {
                    &[]
                };
                let discard = if !POLLED && intake == body::Intake::Discard {
                    len
                } else {
                    0
                };
                (len, bytes, discard)
            }
            admit::Length::Unknown => {
                let plan = admit::Plan::new(intake.retention(), maximum, admit::Length::Unknown);
                match plan.try_admit(maximum, received.len()) {
                    Ok(track) => (track.len(), &[][..], 0),
                    Err(error) => {
                        drop(received);
                        break 'value wire::Failure::Admission(error).into();
                    }
                }
            }
        };
        let target = match reserve.reserve(&quota) {
            Ok(permit) => permit,
            Err(reason) => {
                drop(received);
                drop(source);
                return ControlFlow::Break(unsafe {
                    (*turn_ptr).reject(
                        state,
                        &mut *cursor,
                        life,
                        id,
                        exchange,
                        (),
                        reason.into(),
                        native,
                    )
                });
            }
        };
        let wire = if FRESH && REPEAT {
            view.as_slice()
        } else {
            &[]
        };
        'decode: {
            match received {
                Payload::Chunked(chunks) => {
                    let spans = unsafe {
                        hold::raw::Set::from_parts(view.as_slice(), chunks.into_ranges(), len)
                    };
                    let decoded = match <R::Body as flow::raw::Buffer<'d>>::ranges(spans, scan, len)
                    {
                        Ok(value) => value,
                        Err(error) => {
                            let backing =
                                session::raw::Origin::<R, D::Storage, O::Backing<'_>>::release(
                                    source,
                                );
                            reject_decode::<true, POLLED, _, _>(
                                life,
                                exchange,
                                backing,
                                &error,
                                &mut writer.output.reason,
                            );
                            break 'decode;
                        }
                    };
                    match decoded {
                        ControlFlow::Continue(ranged) => {
                            let mut slot = MaybeUninit::uninit();
                            let value = slot::raw::Vacant::new(&mut slot).insert(ranged);
                            return unsafe {
                                <D as super::Execute<
                                    'env,
                                    'd,
                                    POLLED,
                                    REPEAT,
                                    Q,
                                    FAMILY,
                                    CONNECT,
                                    OP,
                                    ID,
                                    W,
                                    L,
                                    <R::Body as flow::raw::Buffer<'d>>::Ranged<'_, '_, u32>,
                                    Zip,
                                    P::Permit,
                                >>::execute::<true, FRESH, O::Backing<'_>, _, _>(
                                    native,
                                    source,
                                    value,
                                    cursor,
                                    D::wire(wire),
                                    state,
                                    turn_ptr,
                                    life,
                                    id,
                                    exchange,
                                    response,
                                    app,
                                    date,
                                    gzip,
                                    quota,
                                    target,
                                    consumed,
                                    discard,
                                )
                            };
                        }
                        ControlFlow::Break(owned) => {
                            let mut slot = MaybeUninit::uninit();
                            let value = slot::raw::Vacant::new(&mut slot).insert(owned);
                            return unsafe {
                                <D as super::Execute<
                                    'env,
                                    'd,
                                    POLLED,
                                    REPEAT,
                                    Q,
                                    FAMILY,
                                    CONNECT,
                                    OP,
                                    ID,
                                    W,
                                    L,
                                    <R::Body as flow::raw::Codec<'d>>::Output<(), ()>,
                                    Zip,
                                    P::Permit,
                                >>::execute::<true, FRESH, O::Backing<'_>, _, _>(
                                    native,
                                    source,
                                    value,
                                    cursor,
                                    D::wire(wire),
                                    state,
                                    turn_ptr,
                                    life,
                                    id,
                                    exchange,
                                    response,
                                    app,
                                    date,
                                    gzip,
                                    quota,
                                    target,
                                    consumed,
                                    discard,
                                )
                            };
                        }
                    }
                }
                Payload::Streamed(pages) => {
                    let value = match unsafe {
                        <<R::Body as flow::raw::Buffer<'d>>::Ingress as flow::raw::Ingress<
                            'd,
                            R::Body,
                        >>::complete(pages, scan, len)
                    } {
                        Ok(value) => value,
                        Err(rejected) => {
                            let (pages, error) = rejected.into_parts();
                            let backing =
                                session::raw::Origin::<R, D::Storage, O::Backing<'_>>::release(
                                    source,
                                );
                            drop(pages);
                            reject_decode::<true, POLLED, _, _>(
                                life,
                                exchange,
                                backing,
                                &error,
                                &mut writer.output.reason,
                            );
                            break 'decode;
                        }
                    };
                    return unsafe {
                        <D as super::Execute<
                            'env,
                            'd,
                            POLLED,
                            REPEAT,
                            Q,
                            FAMILY,
                            CONNECT,
                            OP,
                            ID,
                            W,
                            L,
                            <R::Body as flow::raw::Codec<'d>>::Output<(), ()>,
                            Zip,
                            P::Permit,
                        >>::execute::<true, FRESH, O::Backing<'_>, _, _>(
                            native,
                            source,
                            value,
                            cursor,
                            D::wire(wire),
                            state,
                            turn_ptr,
                            life,
                            id,
                            exchange,
                            response,
                            app,
                            date,
                            gzip,
                            quota,
                            target,
                            consumed,
                            discard,
                        )
                    };
                }
                payload @ (Payload::Empty | Payload::Inline(_) | Payload::Discarded(_)) => {
                    drop(payload);
                }
            }
            let mut slot = MaybeUninit::uninit();
            let value =
                slot::raw::Vacant::new(&mut slot)
                    .insert(<R::Body as flow::raw::Buffer<'d>>::fresh(bytes, scan, len));
            return unsafe {
                <D as super::Execute<
                    'env,
                    'd,
                    POLLED,
                    REPEAT,
                    Q,
                    FAMILY,
                    CONNECT,
                    OP,
                    ID,
                    W,
                    L,
                    <R::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                    Zip,
                    P::Permit,
                >>::execute::<true, FRESH, O::Backing<'_>, _, _>(
                    native,
                    source,
                    value,
                    cursor,
                    D::wire(wire),
                    state,
                    turn_ptr,
                    life,
                    id,
                    exchange,
                    response,
                    app,
                    date,
                    gzip,
                    quota,
                    target,
                    consumed,
                    discard,
                )
            };
        }
        writer.rewind(&mut native);
        drop(target);
        return ControlFlow::Break(unsafe {
            (*turn_ptr).idle(state, &mut *cursor, native, life, id)
        });
    };
    let source = session::raw::Origin::<R, D::Storage, O::Backing<'_>>::release(source);
    ControlFlow::Break(unsafe {
        (*turn_ptr).reject(
            state,
            &mut *cursor,
            life,
            id,
            exchange,
            source,
            denied,
            native,
        )
    })
}
