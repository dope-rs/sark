mod discard;
mod finish;
mod ready;
mod resume;
use ready::install;

use crate::{
    server::deadline,
    session,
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
    life::{self, sequence},
    route,
};
use sark_http::{h1::framing, payload::fixed, request};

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
    type Buffer: super::Buffering<
            'd,
            Self::Schema,
            Codec = <Self::Schema as route::Own<'d>>::Codec,
            Id = request::Id<'d>,
        >;
    const WORK: [<Self::Buffer as super::Buffering<'d, Self::Schema>>::Work<Self::Tag>; 2];
    const BUFFERED_FINISH: Self::Tag;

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
        O,
    >(
        self: Pin<&mut Self>,
        mut head: super::Parsed<
            O,
            <Self::Schema as request::Fields>::RawHeaders,
            <Self::Schema as route::Schema>::RawParams,
        >,
        framing: framing::Admission,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        message: super::Message<conn::Id<'d, ID>, request::Id<'d>>,
        maximum: usize,
        mut native: session::Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<session::Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w,
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        Self::Schema: route::Schema<Head = Self::Storage>,
        O: super::ReadHead<'input, 'cursor, 'fresh, FRESH, Self::Schema, Self::Storage, Self::Line>,
        O::Head: Borrow<super::QueryInput<Self::Schema, O::Wire>>,
    {
        let state = scope.state;
        let turn = unsafe { &mut *scope.turn };
        let life = &mut *scope.life;
        let exchange = message.exchange;
        let denied = 'body: {
            let mut proof = life.body(exchange);
            let frame_in = match super::admit_head::<EMPTY, Self::Schema, O::Wire>(
                framing.body(),
                maximum,
                &mut head.fields,
                head.origin.head(),
                &mut proof,
            ) {
                Ok(body) => body,
                Err(reason) => break 'body reason,
            };
            let mut scan = Default::default();
            let complete = if EMPTY {
                let start = if FRESH {
                    head.end.wire_len().get() as usize
                } else {
                    0
                };
                (start, Payload::Empty)
            } else {
                match unsafe {
                    turn.receive.buffered::<FRESH, true, BUILD, _, _, Self::Schema, Self::Buffer, Self::Line, _, _, _>(
                        &mut *state, &head, message, super::Decode { frame: frame_in, scan: &mut scan },
                        Self::input_route(Self::WORK[0], Self::WORK[1]), &mut proof,
                    )
                } {
                    Err(error) => break 'body error,
                    Ok(Some(complete)) => complete,
                    Ok(None) => {
                        drop(proof);
                        let (input, source) = head.origin.into_parts();
                        input.consume_max(usize::MAX);
                        drop(source);
                        turn.writer.capture = Default::default();
                        return ControlFlow::Break(if framing.expectation().is_continue() {
                            native.get_mut().truncate(turn.writer.checkpoint);
                            turn.interim(input, native, life)
                        } else {
                            unsafe { turn.idle(state, input, native, life) }
                        });
                    }
                }
            };
            drop(proof);
            life.observe(life::Event::InputFinished(exchange));
            let keep = <super::BodyBuffer<'d, <Self::Schema as route::Own<'d>>::Codec> as flow::raw::Buffer<'d>>::INTAKE.retention();
            let used = complete.0;
            let tags = [Self::EMPTY_TAG, Self::BUFFERED_FINISH];
            let outcome = match &complete.1 {
                Payload::Inline(bound) => {
                    let track = admit::Track::fixed(bound, keep);
                    unsafe {
                        super::buffer_task::<FRESH, _, _, Self::Schema, Self::Line, _, _>(
                            state, &head, message, tags, complete, scan, track,
                        )
                    }
                }
                received => {
                    let track = match admit::Plan::new(keep, maximum, received.length())
                        .try_admit(maximum, received.len())
                    {
                        Ok(track) => track,
                        Err(error) => {
                            drop(complete);
                            break 'body Rejection::Failed(wire::Failure::Admission(error));
                        }
                    };
                    unsafe {
                        super::buffer_task::<FRESH, _, _, Self::Schema, Self::Line, _, _>(
                            state, &head, message, tags, complete, scan, track,
                        )
                    }
                }
            };
            match outcome {
                Err(error) => break 'body error,
                Ok(Poll::Pending) => {
                    let (input, source) = head.origin.into_parts();
                    input.consume_max(used);
                    drop(source);
                    turn.receive.ranges.clear();
                    turn.writer.capture = Default::default();
                    return ControlFlow::Break(unsafe { turn.idle(state, input, native, life) });
                }
                Ok(Poll::Ready(request)) => {
                    let (input, source) = head.origin.into_parts();
                    install::<OP, true, Self, ID, W, L>(
                        self, turn, life, input, message, used, request,
                    );
                    drop(source);
                    return ControlFlow::Break(unsafe { turn.idle(state, input, native, life) });
                }
            }
        };
        let (input, source) = head.origin.into_parts();
        ControlFlow::Break(unsafe { scope.reject(input, exchange, source, denied, native) })
    }

    /// # Safety
    /// The selected request tag must own the matching input storage.
    unsafe fn finish<'out, 'a, 'w, const BUFFERED: bool>(
        self: Pin<&mut Self>,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        native: session::Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<session::Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w,
    {
        let super::RequestScope { state, turn, life } = scope;
        let turn = unsafe { &mut *turn };
        let empty = Self::EMPTY_TAG;
        let (message, outcome) = if BUFFERED {
            let selected =
                state.cast::<super::TaskBuffered<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>>>();
            let message = unsafe { ready::coordinates(selected) };
            let outcome =
                unsafe { super::poll_buffered::<Self::Tag, Self::Schema, _>(selected, empty) }
                    .map_err(|error| wire::Failure::Route(error).body());
            (message, outcome)
        } else {
            let selected =
                state.cast::<super::TaskFinished<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>>>();
            let message = unsafe { ready::coordinates(selected) };
            let outcome = unsafe {
                finish::poll::<Self::Tag, Self::Schema, ID, L>(
                    selected,
                    empty,
                    life,
                    message.exchange,
                )
            };
            (message, outcome)
        };
        match outcome {
            Err(reason) => {
                message.exchange.retire(life, life::Outcome::Rejected);
                turn.writer.capture = Default::default();
                turn.writer.output.reason = Some(reason);
            }
            Ok(Poll::Pending) => {}
            Ok(Poll::Ready(request)) => {
                install::<OP, false, Self, ID, W, L>(self, turn, life, input, message, 0, request);
            }
        }
        ControlFlow::Break(unsafe { turn.idle(state, input, native, life) })
    }

    /// # Safety
    /// State owns this Input and Finished destination with the same body address.
    unsafe fn resume<'out, 'a, 'w, const BUILD: bool, B: admit::Extent, Frame, E>(
        self: Pin<&mut Self>,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        mut scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        work_tag: Self::Tag,
        done_tag: Self::Tag,
        native: session::Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<session::Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w,
        E: From<ingress::Error>,
        wire::Failure: From<E>,
    {
        let selected =
            scope
                .state
                .cast::<super::TaskInput<'d, Self::Tag, Self::Schema, conn::Id<'d, ID>, B, Frame>>(
                );
        let message = unsafe { ready::coordinates(selected) };
        let outcome = unsafe {
            resume::poll::<BUILD, Self::Schema, Self::Tag, ID, B, Frame, E, Self, W, L>(
                progress,
                input,
                &mut scope,
                message.exchange,
                Self::EMPTY_TAG,
                work_tag,
                done_tag,
            )
        };
        let super::RequestScope { state, turn, life } = scope;
        let turn = unsafe { &mut *turn };
        match outcome {
            Err(reason) => {
                turn.writer.output.reason = Some(reason);
            }
            Ok(Poll::Pending) => {}
            Ok(Poll::Ready((consumed, request))) => {
                install::<OP, true, Self, ID, W, L>(
                    self, turn, life, input, message, consumed, request,
                );
            }
        }
        ControlFlow::Break(unsafe { turn.idle(state, input, native, life) })
    }

    /// # Safety
    /// State owns this Input and Finished destination with the same body address.
    unsafe fn discard<'out, 'a, 'w, B: admit::Extent, Frame, E>(
        self: Pin<&mut Self>,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        native: session::Native<'out, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<session::Native<'out, 'a, 'w, 'd, Self, ID, W, L>>
    where
        'd: 'a + 'w,
        wire::Failure: From<E>,
        Self::Schema: route::Own<'d, Codec = ()>,
    {
        let state = scope.state;
        let turn = unsafe { &mut *scope.turn };
        let life = &mut *scope.life;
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
                        selected,
                        Self::EMPTY_TAG,
                        life,
                        exchange,
                    );
                }
                turn.receive.ranges.clear();
                life.diagnostic(&error);
                turn.writer.output.reason = Some(error.body());
                return ControlFlow::Break(unsafe { turn.idle(state, input, native, life) });
            }
            Ok(complete) => complete,
        };
        turn.progress.body = deadline::Body::Progress;
        if complete.is_none() {
            input.consume_max(usize::MAX);
        }
        drop(life.body(exchange));
        let Some(complete) = complete else {
            return ControlFlow::Break(unsafe { turn.idle(state, input, native, life) });
        };
        unsafe {
            discard::finish::<OP, Self, ID, W, L, B, Frame>(
                self, scope, input, exchange, complete, native,
            )
        }
    }
}
