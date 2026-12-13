use core::{borrow::Borrow, mem::MaybeUninit, num::NonZero, ops::ControlFlow};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{
    base::{cell::region, num},
    buffer::storage,
    mem::slot,
};
use sark_core::{
    body::{
        admit,
        flow::{self, Buffer, Codec},
    },
    life::{exchange, sequence},
    request::Read,
    route,
};
use sark_core::{
    http::h1::{field, framing},
    request,
};

use crate::{
    server::deadline,
    session,
    wire::{
        self,
        body::{Immediate, Payload},
        head::Connection,
        parsing::{Reason, Rejection},
        read,
    },
};

pub struct Parsed<'fields, O, H, P, M = request::Layout> {
    pub(super) origin: O,
    pub(super) end: field::End,
    pub(super) layout: M,
    pub(super) params: P,
    pub(super) fields: &'fields mut super::Query<H>,
}

impl<O, H: Copy, P: Copy, M: Copy> Parsed<'_, &O, H, P, M> {
    pub(in crate::session) fn retained<'input, 'cursor: 'input, 'fresh: 'input, Q, Line>(
        &self,
    ) -> Result<super::HeadData<Q, storage::Shared>, wire::Failure>
    where
        Q: route::Schema<RawHeaders = H, RawParams = P>,
        Q::Head: Read<Q, Layout = M>,
        O: super::ReadHead<'input, 'cursor, 'fresh, Q, Q::Head, Line>,
    {
        self.origin.retained(
            self.end.wire_len(),
            self.layout,
            self.params,
            self.fields.raw,
        )
    }
}

impl<O, H: Copy, Params: Copy, M: Copy> Parsed<'_, O, H, Params, M> {
    pub(super) fn reborrow(&mut self) -> Parsed<'_, &O, H, Params, M> {
        Parsed {
            origin: &self.origin,
            end: self.end,
            layout: self.layout,
            params: self.params,
            fields: self.fields,
        }
    }

    pub fn origin(&self) -> &O {
        &self.origin
    }

    pub fn end(&self) -> field::End {
        self.end
    }

    pub fn into_origin(self) -> O {
        self.origin
    }

    pub fn dispatch<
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
        Reply,
        F,
        C,
        S: slot::Shape,
        T: num::raw::Word,
    >(
        mut self,
        framing: framing::Admission<(), ()>,
        state: slot::Empty<'_, S, T>,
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
        R::Head: Read<R, Layout = M>,
        P: super::Reserve<'d, 'q, Q>,
        F: super::Paths<S, super::BufferedIn<'d, R, conn::Id<'d, ID>, NonZero<usize>, read::Fixed>>,
        C: super::Paths<S, super::BufferedIn<'d, R, conn::Id<'d, ID>, usize, ()>, Permit = ()>,
        O: super::ReadHead<'input, 'cursor, 'fresh, R, D::Storage, D::Line>,
        O::Head: Borrow<super::QueryInput<R, O::Wire>>,
        <R::Body as Codec<'d>>::Output<(), ()>: super::Execute<
                'env,
                'd,
                'step,
                'turn,
                session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
                POLLED,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                D,
                Zip,
                P::Permit,
                Reply = Reply,
            >,
        for<'frame> <R::Body as Buffer<'d>>::Ready<'frame>: super::Execute<
                'env,
                'd,
                'step,
                'turn,
                session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
                POLLED,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                D,
                Zip,
                P::Permit,
                Reply = Reply,
            >,
        for<'frame, 'ranges> <R::Body as Buffer<'d>>::Ranged<'frame, 'ranges, u32>: super::Execute<
                'env,
                'd,
                'step,
                'turn,
                session::Ready<'step, 'turn, 'a, 'w, 'd, D, ID, W, L>,
                POLLED,
                FAMILY,
                CONNECT,
                OP,
                ID,
                W,
                L,
                D,
                Zip,
                P::Permit,
                Reply = Reply,
            >,
    {
        use crate::session::serve::Execute;

        region::Seed::scope(&mut (), |seed, ()| {
            let (mut space, reserve) = state.reserve(seed);
            let mut head = self.reborrow();
            let turn = &mut *scope.turn;
            let life = &mut *scope.life;
            let exchange = message.exchange;
            let proof = life.body(exchange);
            let progress = if CONNECT && message.response.connection() == Connection::Close {
                drop(proof);
                Err(Rejection::Failed(wire::Failure::BadRequest))
            } else {
                turn.receive.buffered::<
                    POLLED,
                    false,
                    OP,
                    D,
                    R,
                    super::Input,
                    O,
                    ID,
                    W,
                    L,
                    _,
                    Immediate<'_>,
                    F, C, S, T, _,
                >(
                    &mut space,
                    reserve,
                    &mut head,
                    message,
                    framing.body(),
                    proof,
                )
            };
            let ((consumed, received), scan) = match progress {
                Ok(ControlFlow::Continue((complete, _reserve))) => complete,
                Ok(ControlFlow::Break(work)) => {
                    return scope.await_body(
                        self.origin.into_parts(),
                        framing.expectation(),
                        work,
                        native,
                    );
                }
                Err(denied) => {
                    let (input, source) = self.origin.into_parts();
                    return scope.reject(input, exchange, source, denied, native);
                }
            };
            let mut storage = MaybeUninit::uninit();
            let source = slot::Vacant::new(&mut storage).insert('completed: {
                let error = match head.origin.borrowed(
                    head.end.wire_len(),
                    head.layout,
                    head.params,
                    head.fields.raw,
                ) {
                    Ok(head) => break 'completed head,
                    Err(error) => error,
                };
                drop(received);
                let (input, owner) = self.origin.into_parts();
                return scope.reject(input, exchange, owner, error.into(), native);
            });
            let writer = &mut turn.writer;
            {
                let target = match inputs.stream.reserve(inputs.quota) {
                    Ok(permit) => permit,
                    Err(reason) => {
                        drop(received);
                        drop(source);
                        let (input, owner) = self.origin.into_parts();
                        return scope.reject(input, exchange, owner, reason.into(), native);
                    }
                };
                let inputs = super::Resources {
                    app: inputs.app,
                    gzip: inputs.gzip,
                    quota: [],
                    stream: target,
                };
                let mut discard = 0;
                let (reply, ()) = 'decode: {
                    let (len, bytes): (usize, &[u8]) = match received {
                        Payload::Chunked(chunks) => {
                            let ranges = chunks.take_ranges();
                            let step = 'project: {
                                let spans = match ranges.try_set(head.origin.input().as_slice()) {
                                    Ok(spans) => spans,
                                    Err(error) => {
                                        let error = wire::Failure::Chunk(error.into());
                                        drop(source);
                                        drop(inputs.stream);
                                        let (input, owner) = self.origin.into_parts();
                                        break 'project turn.denied::<true, _, _, _, _>(
                                            input,
                                            life,
                                            exchange,
                                            owner,
                                            error.into(),
                                            native,
                                        );
                                    }
                                };
                                let len = spans.len();
                                let (reply, ()) = {
                                    let decoded = 'ready: {
                                        let error =
                                            match <R::Body as Buffer<'d>>::ranges(spans, scan, len)
                                            {
                                                Ok(value) => break 'ready value,
                                                Err(error) => error,
                                            };
                                        drop(source);
                                        let (input, backing) = self.origin.into_parts();
                                        reject_decode::<true, POLLED, _, _>(
                                            life,
                                            exchange,
                                            backing,
                                            &error,
                                            &mut writer.output.reason,
                                        );
                                        writer.capture = Default::default();
                                        drop(inputs.stream);
                                        break 'project native.idle(turn, None, input, life, None);
                                    };
                                    match decoded {
                                        ControlFlow::Continue(ranged) => {
                                            let mut slot = MaybeUninit::uninit();
                                            let value = slot::Vacant::new(&mut slot).insert(ranged);
                                            <R::Body as Buffer<'d>>::Ranged::<'_, '_, u32>::execute::<
                                                true,
                                                &[u8],
                                                _,
                                                _,
                                            >(
                                                native, source, value, turn, life, message, inputs
                                            )
                                        }
                                        ControlFlow::Break(owned) => {
                                            let mut slot = MaybeUninit::uninit();
                                            let value = slot::Vacant::new(&mut slot).insert(owned);
                                            <R::Body as Codec<'d>>::Output::<(), ()>::execute::<
                                                true,
                                                &[u8],
                                                _,
                                                _,
                                            >(
                                                native, source, value, turn, life, message, inputs
                                            )
                                        }
                                    }
                                };
                                let (input, owner) = self.origin.into_parts();
                                <R::Body as Codec<'d>>::Output::<(), ()>::finish::<true, _>(
                                    (reply, owner),
                                    input.try_prefix(consumed),
                                    0,
                                    super::RequestScope::new(turn, life),
                                    message,
                                )
                            };
                            turn.receive.chunked.recycle(ranges);
                            return step;
                        }
                        Payload::Streamed(pages, len) => {
                            let value = match <<R::Body as Buffer<'d>>::Ingress as flow::Ingress<
                                'd,
                                R::Body,
                            >>::complete(
                                pages, scan, len
                            ) {
                                Ok(value) => value,
                                Err(rejected) => {
                                    let (pages, error) = rejected.into_parts();
                                    drop(source);
                                    let (input, backing) = self.origin.into_parts();
                                    drop(pages);
                                    reject_decode::<true, POLLED, _, _>(
                                        life,
                                        exchange,
                                        backing,
                                        &error,
                                        &mut writer.output.reason,
                                    );
                                    writer.capture = Default::default();
                                    drop(inputs.stream);
                                    return native.idle(turn, None, input, life, None);
                                }
                            };
                            break 'decode <R::Body as Codec<'d>>::Output::<(), ()>::execute::<
                                true,
                                &[u8],
                                _,
                                _,
                            >(
                                native, source, value, turn, life, message, inputs
                            );
                        }
                        Payload::Inline(Immediate::Body(bytes)) => {
                            let keep = <R::Body as Buffer<'d>>::INTAKE.retention();
                            (
                                bytes.len(),
                                if keep == admit::Retention::Retained {
                                    bytes
                                } else {
                                    &[]
                                },
                            )
                        }
                        Payload::Inline(Immediate::Discard(len)) => {
                            discard = len.get();
                            (discard, &[])
                        }
                        Payload::Empty => (0, &[]),
                        Payload::Discarded(len) => (len, &[]),
                    };
                    let mut slot = MaybeUninit::uninit();
                    let value = slot::Vacant::new(&mut slot)
                        .insert(<R::Body as Buffer<'d>>::fresh(bytes, scan, len));
                    <R::Body as Buffer<'d>>::Ready::<'_>::execute::<true, &[u8], _, _>(
                        native, source, value, turn, life, message, inputs,
                    )
                };
                let (input, owner) = self.origin.into_parts();
                <R::Body as Codec<'d>>::Output::<(), ()>::finish::<true, _>(
                    (reply, owner),
                    input.try_prefix(consumed),
                    discard,
                    scope,
                    message,
                )
            }
        })
    }
}

pub(super) fn reject_decode<const HEAD: bool, const POLLED: bool, C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
    backing: impl Sized,
    error: &impl flow::Failure,
    reason: &mut Option<Reason<'_>>,
) {
    if POLLED {
        drop(backing);
    }
    *reason = Some(session::reject::<_, _, HEAD>(
        life,
        exchange,
        Rejection::Decode(error.reject()),
    ));
    life.diagnostic(error);
}
