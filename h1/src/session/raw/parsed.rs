use core::{borrow::Borrow, fmt::Debug, mem::MaybeUninit, ops::ControlFlow, ptr, slice};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{
    buffer::{hold, storage},
    mem::slot,
};
use sark_core::{
    body::{self, admit, flow},
    life::{self, exchange, sequence},
    route,
};
use sark_http::{
    h1::{field, framing},
    payload::fixed,
    request,
};

use crate::{
    server::deadline,
    session,
    wire::{self, body::Payload, head::Connection, parsing::Rejection},
};

pub struct Parsed<O, H, P> {
    pub origin: O,
    pub end: field::End,
    pub layout: request::Layout,
    pub params: P,
    pub fields: super::Query<H>,
}

impl<O, H: Copy, P: Copy> Parsed<O, H, P> {
    /// # Safety
    /// The stored layout and fields identify the unchanged head in this origin.
    pub(in crate::session) unsafe fn retained<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        Q,
        Line,
    >(
        &self,
    ) -> Result<super::HeadData<Q, storage::Shared>, wire::Failure>
    where
        Q: route::Schema<RawHeaders = H, RawParams = P>,
        O: super::ReadHead<'input, 'cursor, 'fresh, Q, Q::Head, Line>,
    {
        unsafe {
            self.origin.retained(
                self.end.wire_len(),
                self.layout,
                self.params,
                self.fields.raw,
            )
        }
    }
}

impl<O, H, Params> Parsed<O, H, Params> {
    /// # Safety
    /// The route owns the selected layout, cursor and turn, and any fresh head ends in the unchanged input.
    /// Use the writer independently until decoding consumes the receive loans.
    pub unsafe fn dispatch<
        'turn,
        'env,
        'd,
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'step,
        'a,
        'w,
        'q,
        const POLLED: bool,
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
    >(
        mut self,
        framing: framing::Admission<(), ()>,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        message: super::Message<conn::Id<'d, ID>, ()>,
        inputs: super::Resources<'env, 'q, D::State, Zip, P, Q>,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
    ) -> session::Step<'step, 'turn, 'd>
    where
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        ID: Identity,
        W: Spec + 'd,
        D: super::Head<'env, 'd, ID, W, L, OP, Schema = R, Storage = <R as route::Schema>::Head>,
        R: route::Schema<RawHeaders = H, RawParams = Params>,
        P: super::Reserve<'d, 'q, Q>,
        O: super::ReadHead<'input, 'cursor, 'fresh, R, D::Storage, D::Line>,
        O::Head: Borrow<super::QueryInput<R, O::Wire>>,
        <R::Body as flow::raw::Codec<'d>>::Output<(), ()>:
            super::Execute<'env, 'd, POLLED, FAMILY, CONNECT, OP, ID, W, L, D, Zip, P::Permit>,
        for<'frame> <R::Body as flow::raw::Buffer<'d>>::Ready<'frame>:
            super::Execute<'env, 'd, POLLED, FAMILY, CONNECT, OP, ID, W, L, D, Zip, P::Permit>,
        for<'frame, 'ranges> <R::Body as flow::raw::Buffer<'d>>::Ranged<'frame, 'ranges, u32>:
            super::Execute<'env, 'd, POLLED, FAMILY, CONNECT, OP, ID, W, L, D, Zip, P::Permit>,
    {
        use crate::session::raw::Execute;
        use sark_core::body::flow::raw::{Buffer, Codec};

        let state = scope.state;
        let turn_ptr = scope.turn;
        let life = &mut *scope.life;
        let exchange = message.exchange;
        let turn = unsafe { &mut *turn_ptr };
        let proof = life.body(exchange);
        let progress = if CONNECT && message.response.connection() == Connection::Close {
            drop(proof);
            Err(Rejection::Failed(wire::Failure::BadRequest))
        } else {
            unsafe {
                turn.receive.buffered::<
                    POLLED,
                    false,
                    OP,
                    D,
                    R,
                    super::BufferedInput<'d, D::Tag, R, conn::Id<'d, ID>, usize, ()>,
                    O,
                    ID,
                    W,
                    L,
                    _,
                >(
                    &mut *state,
                    &mut self,
                    message,
                    framing.body(),
                    [(); 2],
                    proof,
                )
            }
        };
        let ((consumed, received), scan) = match progress {
            Ok(Some(complete)) => complete,
            pending @ Ok(None) => {
                drop(pending);
                return unsafe {
                    scope.await_body(self.origin.into_parts(), framing.expectation(), native)
                };
            }
            Err(denied) => {
                let (input, source) = self.origin.into_parts();
                return unsafe { scope.reject(input, exchange, source, denied, native) };
            }
        };
        let Self {
            origin,
            end,
            layout,
            params,
            fields,
        } = self;
        let (input, source) = origin.into_parts();
        let cursor = ptr::from_mut(&mut *input);
        let view = unsafe { &*cursor }.view();
        let mut storage = MaybeUninit::uninit();
        let source = slot::Vacant::new(&mut storage).insert('completed: {
            let rejected = match unsafe {
                O::complete(source, view, end.wire_len(), layout, params, fields.raw)
            } {
                Ok(head) => break 'completed head,
                Err(rejected) => rejected,
            };
            let (owner, error) = rejected.into_parts();
            drop(received);
            return unsafe { scope.reject(input, exchange, owner, error.into(), native) };
        });
        let writer = unsafe { &mut (*turn_ptr).writer };
        {
            let target = match inputs.stream.reserve(inputs.quota) {
                Ok(permit) => permit,
                Err(reason) => {
                    drop(received);
                    drop(source);
                    return unsafe {
                        scope.reject(&mut *cursor, exchange, (), reason.into(), native)
                    };
                }
            };
            let inputs = super::Resources {
                app: inputs.app,
                gzip: inputs.gzip,
                quota: [],
                stream: target,
            };
            let mut advance = super::Consumption {
                input: cursor,
                consumed,
                discard: 0,
            };
            'decode: {
                let (len, bytes) = match received {
                    Payload::Chunked(chunks) => {
                        let len = chunks.len();
                        let spans = unsafe {
                            hold::raw::Set::from_parts(view.as_slice(), chunks.into_ranges(), len)
                        };
                        let decoded =
                            match <R::Body as flow::raw::Buffer<'d>>::ranges(spans, scan, len) {
                                Ok(value) => value,
                                Err(error) => {
                                    let backing =
                                        super::Origin::<R, D::Storage, O::Backing<'_>>::release(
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
                                let value = slot::Vacant::new(&mut slot).insert(ranged);
                                return unsafe {
                                    <R::Body as Buffer<'d>>::Ranged::<'_, '_, u32>::execute::<
                                        true,
                                        true,
                                        O::Backing<'_>,
                                        _,
                                        _,
                                    >(
                                        native, source, value, advance, scope, message, inputs
                                    )
                                };
                            }
                            ControlFlow::Break(owned) => {
                                let mut slot = MaybeUninit::uninit();
                                let value = slot::Vacant::new(&mut slot).insert(owned);
                                return unsafe {
                                    <R::Body as Codec<'d>>::Output::<(), ()>::execute::<
                                        true,
                                        true,
                                        O::Backing<'_>,
                                        _,
                                        _,
                                    >(
                                        native, source, value, advance, scope, message, inputs
                                    )
                                };
                            }
                        }
                    }
                    Payload::Streamed(pages, len) => {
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
                                    super::Origin::<R, D::Storage, O::Backing<'_>>::release(source);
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
                            <R::Body as Codec<'d>>::Output::<(), ()>::execute::<
                                true,
                                true,
                                O::Backing<'_>,
                                _,
                                _,
                            >(
                                native, source, value, advance, scope, message, inputs
                            )
                        };
                    }
                    Payload::Inline(bound, bytes) => {
                        let len = bound.declared().get();
                        let intake = <R::Body as Buffer<'d>>::INTAKE;
                        let bytes = if intake.retention() == admit::Retention::Retained {
                            // SAFETY: buffered checked this exact range in the unchanged cursor.
                            // Only discarded bodies skip that check; advance follows the borrow.
                            unsafe { slice::from_raw_parts(bytes.as_ptr(), len) }
                        } else {
                            if !POLLED && intake == body::Intake::Discard {
                                advance.discard = len;
                            }
                            &[]
                        };
                        (len, bytes)
                    }
                    Payload::Empty => (0, &[][..]),
                    Payload::Discarded(len) => (len, &[][..]),
                };
                let mut slot = MaybeUninit::uninit();
                let value =
                    slot::Vacant::new(&mut slot)
                        .insert(<R::Body as flow::raw::Buffer<'d>>::fresh(bytes, scan, len));
                return unsafe {
                    <R::Body as Buffer<'d>>::Ready::<'_>::execute::<true, true, O::Backing<'_>, _, _>(
                        native, source, value, advance, scope, message, inputs,
                    )
                };
            }
            writer.capture = Default::default();
            drop(inputs.stream);
            unsafe { native.idle(&mut *turn_ptr, &*state, &mut *cursor, life, None) }
        }
    }
}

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
