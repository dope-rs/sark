use core::{borrow::Borrow, mem::MaybeUninit, ops::ControlFlow, ptr};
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
    route,
};
use sark_http::{
    h1::{field, framing},
    request,
};

use crate::{
    server::deadline,
    session,
    wire::{self, InputError, body::Payload, head::Connection, parsing::Rejection},
};

pub struct Parsed<O, H, P> {
    pub origin: O,
    pub end: field::End,
    pub layout: request::Layout,
    pub params: P,
    pub fields: H,
}

impl<O, H: Copy, P: Copy> Parsed<O, H, P> {
    /// # Safety
    /// The stored layout and fields identify the unchanged head in this origin.
    pub(in crate::session) unsafe fn retained<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        const FRESH: bool,
        Q,
        Line,
    >(
        &self,
    ) -> Result<super::HeadData<Q, storage::Shared>, wire::Failure>
    where
        Q: route::Schema<RawHeaders = H, RawParams = P>,
        O: super::ReadHead<'input, 'cursor, 'fresh, FRESH, Q, Q::Head, Line>,
    {
        unsafe {
            self.origin
                .retained(self.end.wire_len(), self.layout, self.params, self.fields)
        }
    }
}

impl<O, H, Params> Parsed<O, H, Params> {
    /// # Safety
    /// The route owns the selected request layout, cursor and turn until dispatch consumes the head and body.
    /// The receive ranges may still be lent. Use the writer independently until decode consumes them.
    pub unsafe fn dispatch<
        'env,
        'd,
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        const FRESH: bool,
        const EMPTY: bool,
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
    >(
        mut self,
        framing: framing::Admission,
        scope: session::Scope<'_, '_, 'd, D, ID, W, L>,
        message: super::Message<conn::Id<'d, ID>, ()>,
        inputs: super::Resources<'env, '_, D::State, D::Date<'_>, Zip, P, Q>,
        maximum: usize,
        mut native: session::Native<'out, 'a, 'w, 'd, D, ID, W, L>,
    ) -> ControlFlow<session::Completion, session::Native<'out, 'a, 'w, 'd, D, ID, W, L>>
    where
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        ID: Identity,
        W: Spec + 'd,
        D: super::Head<'env, 'd, ID, W, L, OP, Schema = R, Storage = <R as route::Schema>::Head>,
        R: route::Schema<RawHeaders = H, RawParams = Params>,
        P: super::Reserve<'d, Q>,
        O: super::ReadHead<'input, 'cursor, 'fresh, FRESH, R, D::Storage, D::Line>,
        O::Head: Borrow<super::QueryInput<R, O::Wire>>,
        <R::Body as flow::raw::Codec<'d>>::Output<(), ()>: super::Execute<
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
                D,
                Zip,
                P::Permit,
            >,
        for<'frame> <R::Body as flow::raw::Buffer<'d>>::Ready<'frame>: super::Execute<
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
                D,
                Zip,
                P::Permit,
            >,
        for<'frame, 'ranges> <R::Body as flow::raw::Buffer<'d>>::Ranged<'frame, 'ranges, u32>:
            super::Execute<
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
                    D,
                    Zip,
                    P::Permit,
                >,
    {
        use crate::session::raw::Execute;
        use sark_core::body::flow::raw::{Buffer, Codec};

        let state = scope.state;
        let turn_ptr = scope.turn;
        let life = &mut *scope.life;
        let exchange = message.exchange;
        let (consumed, received, mut scan);
        'admitted: {
            let denied = 'head: {
                let mut proof = life.body(exchange);
                if CONNECT && message.response.connection() == Connection::Close {
                    break 'head Rejection::Failed(wire::Failure::BadRequest);
                }
                let frame_in = match super::admit_head::<EMPTY, R, O::Wire>(
                    framing.body(),
                    maximum,
                    &mut self.fields,
                    self.origin.head(),
                    &mut proof,
                ) {
                    Ok(body) => body,
                    Err(reason) => break 'head reason,
                };
                scan = Default::default();
                (consumed, received) = if EMPTY {
                    drop(proof);
                    let start = if FRESH {
                        self.end.wire_len().get() as usize
                    } else {
                        0
                    };
                    (start, Payload::Empty)
                } else {
                    let turn = unsafe { &mut *turn_ptr };
                    let progress = unsafe {
                        turn.receive.buffered::<
                            FRESH,
                            POLLED,
                            false,
                            D::Tag,
                            D::Request,
                            R,
                            super::BufferedInput<'d, D::Tag, R, conn::Id<'d, ID>, usize, ()>,
                            D::Line,
                            O,
                            _,
                            _,
                        >(
                            &mut *state,
                            &self,
                            message,
                            super::Decode {
                                frame: frame_in,
                                scan: &mut scan,
                            },
                            D::input_route((), ()),
                            proof,
                        )
                    };
                    match progress {
                        Ok(Some(complete)) => complete,
                        pending @ Ok(None) => {
                            drop(pending);
                            let (input, source) = self.origin.into_parts();
                            input.consume_max(usize::MAX);
                            drop(source);
                            turn.writer.capture = Default::default();
                            return ControlFlow::Break(if framing.expectation().is_continue() {
                                native.get_mut().truncate(turn.writer.checkpoint);
                                turn.interim(input, native, life)
                            } else {
                                turn.idle(unsafe { &*state }, input, native, life)
                            });
                        }
                        Err(error) => break 'head error,
                    }
                };
                break 'admitted;
            };
            let (input, source) = self.origin.into_parts();
            return ControlFlow::Break(unsafe {
                scope.reject(input, exchange, source, denied, native)
            });
        }
        let Self {
            origin,
            end,
            layout,
            params,
            fields,
        } = self;
        let start = if FRESH {
            end.wire_len().get() as usize
        } else {
            0
        };
        let (input, source) = origin.into_parts();
        let cursor = ptr::from_mut(&mut *input);
        let view = unsafe { &*cursor }.view();
        let mut storage = MaybeUninit::uninit();
        let source = slot::raw::Vacant::new(&mut storage).insert('completed: {
            let rejected = match unsafe {
                O::complete(source, view, end.wire_len(), layout, params, fields)
            } {
                Ok(head) => break 'completed head,
                Err(rejected) => rejected,
            };
            let (owner, error) = rejected.into_parts();
            drop(received);
            return ControlFlow::Break(unsafe {
                scope.reject(input, exchange, owner, error.into(), native)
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
                    let plan =
                        admit::Plan::new(intake.retention(), maximum, admit::Length::Unknown);
                    match plan.try_admit(maximum, received.len()) {
                        Ok(track) => (track.len(), &[][..], 0),
                        Err(error) => {
                            drop(received);
                            break 'value wire::Failure::Admission(error).into();
                        }
                    }
                }
            };
            let target = match inputs.stream.reserve(&inputs.quota) {
                Ok(permit) => permit,
                Err(reason) => {
                    drop(received);
                    drop(source);
                    return ControlFlow::Break(unsafe {
                        scope.reject(&mut *cursor, exchange, (), reason.into(), native)
                    });
                }
            };
            let wire = if FRESH && REPEAT {
                view.as_slice()
            } else {
                &[]
            };
            let inputs = super::Resources {
                app: inputs.app,
                date: inputs.date,
                gzip: inputs.gzip,
                quota: inputs.quota,
                stream: target,
            };
            let advance = super::Consumption {
                input: cursor,
                wire: D::wire(wire),
                consumed,
                discard,
            };
            'decode: {
                match received {
                    Payload::Chunked(chunks) => {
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
                                    super::reject_decode::<true, POLLED, _, _>(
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
                                    <R::Body as Buffer<'d>>::Ranged::<'_, '_, u32>::execute::<
                                        true,
                                        FRESH,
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
                                let value = slot::raw::Vacant::new(&mut slot).insert(owned);
                                return unsafe {
                                    <R::Body as Codec<'d>>::Output::<(), ()>::execute::<
                                        true,
                                        FRESH,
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
                                    super::Origin::<R, D::Storage, O::Backing<'_>>::release(source);
                                drop(pages);
                                super::reject_decode::<true, POLLED, _, _>(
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
                                FRESH,
                                O::Backing<'_>,
                                _,
                                _,
                            >(
                                native, source, value, advance, scope, message, inputs
                            )
                        };
                    }
                    payload @ (Payload::Empty | Payload::Inline(_) | Payload::Discarded(_)) => {
                        drop(payload);
                    }
                }
                let mut slot = MaybeUninit::uninit();
                let value = slot::raw::Vacant::new(&mut slot)
                    .insert(<R::Body as flow::raw::Buffer<'d>>::fresh(bytes, scan, len));
                return unsafe {
                    <R::Body as Buffer<'d>>::Ready::<'_>::execute::<true, FRESH, O::Backing<'_>, _, _>(
                        native, source, value, advance, scope, message, inputs,
                    )
                };
            }
            writer.rewind(&mut native);
            drop(inputs.stream);
            return ControlFlow::Break(unsafe {
                (*turn_ptr).idle(&*state, &mut *cursor, native, life)
            });
        };
        let source = super::Origin::<R, D::Storage, O::Backing<'_>>::release(source);
        ControlFlow::Break(unsafe { scope.reject(&mut *cursor, exchange, source, denied, native) })
    }
}
