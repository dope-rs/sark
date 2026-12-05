mod discard;
mod finish;
mod ready;
mod resume;
use ready::install;

use crate::{
    server::deadline,
    session::{self, Empty},
    wire::{
        self,
        body::{Complete, Payload},
        parsing::Rejection,
        response::Context,
    },
};
use core::{borrow::Borrow, ops::ControlFlow, pin::Pin, task::Poll};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use sark_core::{
    body::{admit, flow, ingress},
    life::{self, exchange, sequence},
    manifold::Content,
    route,
};
use sark_http::{
    h1::{chunk, field, framing},
    payload::fixed,
    request,
};

/// # Safety
/// On success the matching final task slot is initialized, published and parked exactly once.
/// On rejection the request is consumed before publication, quota debit or parking.
pub unsafe trait Task<'env, 'd, ID, W, L, const OP: usize>:
    session::raw::Head<'env, 'd, ID, W, L, OP>
where
    ID: Identity,
    W: Spec + 'd,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
    Self::Schema: route::Own<'d>,
{
    fn try_start(
        self: Pin<&mut Self>,
        request: <Self::Schema as route::Own<'d>>::Ready,
        id: request::Id<'d>,
        response: Context,
        active: &mut Self::Activity,
    ) -> Result<(), fixed::Body<'d>>;

    /// # Safety
    /// The selected root owns the exact input/work layouts and their tags.
    unsafe fn receive<
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'out,
        'a,
        'w,
        const FRESH: bool,
        const EMPTY: bool,
        const BUILD: bool,
        B,
        O,
    >(
        self: Pin<&mut Self>,
        origin: O,
        end: field::End,
        mut fields: <Self::Schema as request::Fields>::RawHeaders,
        params: <Self::Schema as route::Schema>::RawParams,
        framing: framing::Admission,
        layout: request::Layout,
        response: Context,
        req_id: request::Id<'d>,
        exchange: exchange::Id<conn::Id<'d, ID>, u64>,
        start: usize,
        state: *mut Self::Request,
        turn: &mut super::Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        id: conn::Id<'d, ID>,
        maximum: usize,
        limits: &chunk::Limit,
        empty: Self::Tag,
        tag_fix: Self::Tag,
        tag_dyn: Self::Tag,
        work_fix: B::Work<Self::Tag>,
        work_dyn: B::Work<Self::Tag>,
        done_tag: Self::Tag,
        mut native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        Self::Schema: route::Schema<Head = Self::Storage>,
        B: super::Buffering<
                'd,
                Self::Schema,
                Codec = <Self::Schema as route::Own<'d>>::Codec,
                Id = request::Id<'d>,
            >,
        O: super::ReadHead<'input, 'cursor, 'fresh, FRESH, Self::Schema, Self::Storage, Self::Line>,
        O::Head: Borrow<super::QueryInput<Self::Schema, O::Wire>>,
    {
        let denied = 'body: {
            let mut proof = life.body(exchange);
            let frame_in = match super::admit_head::<EMPTY, Self::Schema, O::Wire>(
                framing.body(),
                maximum,
                &mut fields,
                origin.head(),
                &mut proof,
            ) {
                Ok(body) => body,
                Err(reason) => break 'body reason,
            };
            let mut scan = Default::default();
            let (used, received) = if EMPTY {
                (start, Payload::Empty)
            } else {
                match unsafe {
                    turn.receive
                        .buffered::<FRESH, true, BUILD, _, _, Self::Schema, B, Self::Line, _, _, _>(
                            &mut *state,
                            &origin,
                            end.wire_len(),
                            layout,
                            params,
                            fields,
                            response,
                            exchange,
                            req_id,
                            start,
                            frame_in,
                            maximum,
                            limits,
                            &mut scan,
                            empty,
                            tag_fix,
                            tag_dyn,
                            work_fix,
                            work_dyn,
                            &mut proof,
                        )
                } {
                    Err(error) => break 'body error,
                    Ok(Some(complete)) => complete,
                    Ok(None) => {
                        drop(proof);
                        let (input, source) = origin.into_parts();
                        input.consume_max(usize::MAX);
                        drop(source);
                        turn.writer.capture = Default::default();
                        return ControlFlow::Break(if framing.expectation().is_continue() {
                            native.get_mut().truncate(turn.writer.checkpoint);
                            turn.interim(input, native, life, id)
                        } else {
                            unsafe { turn.idle(state, input, native, life, id) }
                        });
                    }
                }
            };
            drop(proof);
            life.observe(life::Event::InputFinished(exchange));
            let keep =
                <<<Self::Schema as route::Own<'d>>::Codec as flow::raw::Codec<'d>>::Buffer as flow::raw::Buffer<'d>>::INTAKE
                    .retention();
            let outcome = match &received {
                Payload::Inline(bound) => unsafe {
                    super::buffer_task::<FRESH, _, _, Self::Schema, Self::Line, _>(
                        state,
                        response,
                        exchange,
                        empty,
                        done_tag,
                        &origin,
                        end.wire_len(),
                        layout,
                        params,
                        fields,
                        req_id,
                        start,
                        used,
                        admit::Track::fixed(bound, keep),
                        received,
                        scan,
                    )
                },
                _ => {
                    let track = match admit::Plan::new(keep, maximum, received.length())
                        .try_admit(maximum, received.len())
                    {
                        Ok(track) => track,
                        Err(error) => {
                            drop(received);
                            break 'body Rejection::Failed(wire::Failure::Admission(error));
                        }
                    };
                    unsafe {
                        super::buffer_task::<FRESH, _, _, Self::Schema, Self::Line, _>(
                            state,
                            response,
                            exchange,
                            empty,
                            done_tag,
                            &origin,
                            end.wire_len(),
                            layout,
                            params,
                            fields,
                            req_id,
                            start,
                            used,
                            track,
                            received,
                            scan,
                        )
                    }
                }
            };
            match outcome {
                Err(error) => break 'body error,
                Ok(Poll::Pending) => {
                    let (input, source) = origin.into_parts();
                    input.consume_max(used);
                    drop(source);
                    turn.receive.ranges.clear();
                    turn.writer.capture = Default::default();
                    return ControlFlow::Break(unsafe {
                        turn.idle(state, input, native, life, id)
                    });
                }
                Ok(Poll::Ready(request)) => {
                    let (input, source) = origin.into_parts();
                    return unsafe {
                        install::<OP, true, Self, ID, W, L, _>(
                            self, state, turn, input, life, source, exchange, req_id, response,
                            used, request, native,
                        )
                    };
                }
            }
        };
        let (input, source) = origin.into_parts();
        ControlFlow::Break(unsafe {
            turn.reject(state, input, life, id, exchange, source, denied, native)
        })
    }

    /// # Safety
    /// The selected request tag must own the matching input storage.
    unsafe fn finish<'out, 'a, 'w, const BUFFERED: bool>(
        self: Pin<&mut Self>,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut super::Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        empty: Self::Tag,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
    {
        let (exchange, id, response, outcome) = if BUFFERED {
            let selected =
                state.cast::<super::TaskBuffered<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>>>();
            let (exchange, id, response) = unsafe { ready::coordinates(selected) };
            let outcome =
                unsafe { super::poll_buffered::<Self::Tag, Self::Schema, _>(selected, empty) }
                    .map_err(|error| wire::Failure::Route(error).body());
            (exchange, id, response, outcome)
        } else {
            let selected =
                state.cast::<super::TaskFinished<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>>>();
            let (exchange, id, response) = unsafe { ready::coordinates(selected) };
            let outcome = unsafe {
                finish::poll::<Self::Tag, Self::Schema, ID, L>(selected, empty, life, exchange)
            };
            (exchange, id, response, outcome)
        };
        match outcome {
            Err(reason) => {
                exchange.retire(life, life::Outcome::Rejected);
                turn.writer.capture = Default::default();
                turn.writer.output.reason = Some(reason);
            }
            Ok(Poll::Pending) => {}
            Ok(Poll::Ready(request)) => {
                return unsafe {
                    install::<OP, false, Self, ID, W, L, _>(
                        self,
                        state,
                        turn,
                        input,
                        life,
                        (),
                        exchange,
                        id,
                        response,
                        0,
                        request,
                        native,
                    )
                };
            }
        }
        ControlFlow::Break(unsafe { turn.idle(state, input, native, life, exchange.connection()) })
    }

    /// # Safety
    /// State owns this Input and Finished destination with the same body address.
    unsafe fn resume<'out, 'a, 'w, const BUILD: bool, B: admit::Extent, Frame, E>(
        self: Pin<&mut Self>,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut super::Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        empty: Self::Tag,
        work_tag: Self::Tag,
        done_tag: Self::Tag,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        E: From<ingress::Error>,
        wire::Failure: From<E>,
    {
        let selected =
            state
                .cast::<super::TaskInput<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>, B, Frame>>(
                );
        let (exchange, id, response) = unsafe { ready::coordinates(selected) };
        let outcome = unsafe {
            resume::poll::<BUILD, Self::Schema, Self::Tag, ID, B, Frame, E, _, _, L>(
                progress, input, selected, turn, life, exchange, empty, work_tag, done_tag,
            )
        };
        match outcome {
            Err(reason) => {
                turn.writer.output.reason = Some(reason);
            }
            Ok(Poll::Pending) => {}
            Ok(Poll::Ready((consumed, request))) => {
                return unsafe {
                    install::<OP, true, Self, ID, W, L, _>(
                        self,
                        state,
                        turn,
                        input,
                        life,
                        (),
                        exchange,
                        id,
                        response,
                        consumed,
                        request,
                        native,
                    )
                };
            }
        }
        ControlFlow::Break(unsafe { turn.idle(state, input, native, life, exchange.connection()) })
    }

    /// # Safety
    /// State owns this Input and Finished destination with the same body address.
    unsafe fn discard<'out, 'a, 'w, B: admit::Extent, Frame, E>(
        self: Pin<&mut Self>,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        state: *mut Self::Request,
        turn: &mut super::Turn<'_, 'd, Self::Activity, L::Session, Self::Switch, L::Response>,
        life: &mut L,
        empty: Self::Tag,
        native: Empty<
            'out,
            'a,
            'w,
            'd,
            ID,
            W,
            Content<'d, Self::Frame>,
            L::TransportTag,
            Self::Mode,
        >,
    ) -> ControlFlow<
        session::Completion,
        Empty<'out, 'a, 'w, 'd, ID, W, Content<'d, Self::Frame>, L::TransportTag, Self::Mode>,
    >
    where
        'd: 'a + 'w,
        wire::Failure: From<E>,
        Self::Schema: route::Own<'d, Codec = ()>,
    {
        let selected = state.cast::<super::DiscardedTaskInput<
            'd,
            Self::Tag,
            Self::Schema,
            conn::Id<'d, ID>,
            B,
            Frame,
        >>();
        let exchange = unsafe { (*selected).exchange };
        let complete = match progress {
            Err(error) => {
                let error = wire::Failure::from(error);
                unsafe {
                    discard::cancel::<Self::Schema, _, B, Frame, ID, L>(
                        selected, empty, life, exchange,
                    );
                }
                turn.receive.ranges.clear();
                life.diagnostic(&error);
                turn.writer.output.reason = Some(error.body());
                return ControlFlow::Break(unsafe {
                    turn.idle(state, input, native, life, exchange.connection())
                });
            }
            Ok(complete) => complete,
        };
        turn.progress.body = deadline::Body::Progress;
        if complete.is_none() {
            input.consume_max(usize::MAX);
        }
        drop(life.body(exchange));
        let Some(complete) = complete else {
            return ControlFlow::Break(unsafe {
                turn.idle(state, input, native, life, exchange.connection())
            });
        };
        unsafe {
            discard::finish::<OP, Self, ID, W, L, B, Frame>(
                self, selected, state, turn, input, life, exchange, complete, empty, native,
            )
        }
    }
}
