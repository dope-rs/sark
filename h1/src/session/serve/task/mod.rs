mod discard;
pub(super) mod finish;
mod ready;
mod resume;

use crate::{
    server::deadline,
    session::{self, serve},
    wire::{
        self,
        body::{Complete, Payload},
        parsing::Rejection,
        read,
        response::Context,
    },
};
use core::{borrow::Borrow, num::NonZero, ops::ControlFlow, pin::Pin, task::Poll};
use dope::{
    core::driver::route::Identity,
    manifold::network::{listener::conn, wire::Spec},
};
use o3::{
    base::{cell::region, num},
    buffer::write::consume::Consume as _,
    mem::slot,
};
use sark_core::{
    body::{self, admit, flow, ingress},
    decode,
    life::{self, sequence},
    route,
};
use sark_core::{http::h1::framing, request};

pub trait Task<'env, 'd, ID, W, L, const OP: usize>: serve::Head<'env, 'd, ID, W, L, OP>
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

    fn try_start<'a>(
        self: Pin<&mut Self>,
        request: <Self::Schema as route::Own<'d>>::Ready,
        id: request::Id<'d>,
        response: Context,
        active: super::Start<'a, Self::Activity>,
    ) -> super::Installed<'a, 'd>;

    fn receive<
        'turn,
        'input,
        'cursor: 'input,
        'fresh: 'input,
        'step,
        'a,
        'w,
        const BUILD: bool,
        O,
        F,
        C,
        Buffered,
        S: slot::Shape,
        T: num::raw::Word,
    >(
        self: Pin<&mut Self>,
        mut parsed: super::RequestHead<'_, O, Self::Schema>,
        framing: framing::Admission<(), ()>,
        state: slot::Empty<'_, S, T>,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        message: super::Message<conn::Id<'d, ID>, request::Id<'d>>,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>>
    where
        L: deadline::Mode<'d, ID, TransportTag: 'd>,
        Self::Schema: route::Schema<Head = Self::Storage>,
        O: super::ReadHead<'input, 'cursor, 'fresh, Self::Binding, Self::Storage>,
        O::Head: Borrow<super::QueryInput<Self::Schema, O::Wire>>,
        F: serve::Paths<
                S,
                serve::BufferedSlot<
                    'd,
                    Self::Schema,
                    Self::Buffer,
                    conn::Id<'d, ID>,
                    NonZero<usize>,
                    read::Fixed,
                >,
            >,
        C: serve::Paths<
                S,
                serve::BufferedSlot<'d, Self::Schema, Self::Buffer, conn::Id<'d, ID>, usize, ()>,
                Permit = (),
            >,
        Buffered: slot::Path<S, Value = serve::TaskBuffered<'d, Self::Schema, conn::Id<'d, ID>>>,
    {
        let exchange = message.exchange;
        let outcome = region::Seed::scope(&mut (), |seed, ()| {
            let mut head = parsed.reborrow();
            let (mut space, reserve) = state.reserve(seed);
            let ((complete, scan), reserve) = match scope.turn.receive.buffered::<
                true, BUILD, OP, Self, Self::Schema, Self::Buffer, O, ID, W, L, _,
                admit::Bound<NonZero<usize>>, F, C, S, T, _,
            >(
                &mut space, reserve, &mut head, message, framing.body(), scope.life.body(exchange),
            )? {
                ControlFlow::Continue(complete) => complete,
                ControlFlow::Break(work) => return Ok(ControlFlow::Break(work)),
            };
            scope.life.observe(life::Event::InputFinished(exchange));
            let keep =
                <super::BodyBuffer<'d, <Self::Schema as route::Own<'d>>::Codec> as flow::Buffer<
                    'd,
                >>::INTAKE
                    .retention();
            let used = complete.0;
            let prepared = match &complete.1 {
                Payload::Inline(bound) => {
                    let track = admit::Track::fixed(bound, keep);
                    super::buffer_task::<Self::Schema, Self::Line, Self::Binding, _>(
                        &head, message.id, complete, scan, track,
                    )
                }
                received => {
                    let maximum = Self::LIMIT.maximum();
                    let track = admit::Plan::new(keep, maximum, received.length())
                        .try_admit(maximum, received.len())
                        .map_err(wire::Failure::Admission)?;
                    super::buffer_task::<Self::Schema, Self::Line, Self::Binding, _>(
                        &head, message.id, complete, scan, track,
                    )
                }
            }?;
            let (fields, body) = match prepared {
                ControlFlow::Break(ready) => {
                    return Ok(ControlFlow::Continue((used, Poll::Ready(ready))));
                }
                ControlFlow::Continue(parts) => parts,
            };
            let output = space.place::<Buffered>(&reserve);
            let mut selected = region::Seed::scope(&mut (), |seed, ()| {
                let (request, tail, join) = output.fields(seed);
                let request = decode::State::try_buffered(request, fields, message.id, body)?;
                Ok(join.insert(message.response, message.exchange, request, tail.insert(())))
            })
            .map_err(Rejection::Decode)?;
            let progress = selected
                .get_mut()
                .head
                .body
                .poll(body::DEFAULT_BUILD_STEP_BUDGET);
            let poll = match progress {
                Poll::Pending => {
                    reserve.insert::<Buffered>(selected);
                    Poll::Pending
                }
                Poll::Ready(part) => finish::buffered::<Self::Schema, _>(selected.into(), part)?,
            };
            Ok(ControlFlow::Continue((used, poll)))
        });
        let origin = parsed.into_origin();
        let (used, poll) = match outcome {
            Ok(ControlFlow::Break(work)) => {
                return scope.await_body(origin.into_parts(), framing.expectation(), work, native);
            }
            Ok(ControlFlow::Continue(done)) => done,
            Err(reason) => {
                let (input, source) = origin.into_parts();
                return scope.reject(input, exchange, source, reason, native);
            }
        };
        let serve::RequestScope { turn, life } = scope;
        let (input, source) = origin.into_parts();
        let Poll::Ready(request) = poll else {
            input.consume_max(used);
            drop(source);
            turn.writer.capture = Default::default();
            return native.idle(turn, true, input, life, None);
        };
        let started = ready::install::<OP, true, Self, ID, W, L>(
            self, turn, life, input, message, used, request,
        );
        drop(source);
        native.idle(turn, None, input, life, started)
    }

    fn finish<'turn, 'step, 'a, 'w, S: slot::Shape, T: num::raw::Word>(
        self: Pin<&mut Self>,
        mut selected: serve::Selected<
            '_,
            serve::TaskFinished<'d, Self::Schema, conn::Id<'d, ID>>,
            S,
            T,
        >,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>>
    where
        L: deadline::Mode<'d, ID>,
    {
        let live = selected.get_mut();
        let message = ready::coordinates(live);
        let mut event = scope.life.body(message.exchange);
        let outcome = match finish::poll::<Self::Schema>(&mut live.head, &mut event) {
            Poll::Pending => Ok(Poll::Pending),
            Poll::Ready(part) => {
                let (_, request, _) = selected.withdraw().split();
                finish::complete::<Self::Schema>(request, part, &mut event)
            }
        };
        drop(event);
        ready::parked::<OP, Self, ID, W, L>(self, input, scope, message, outcome, native)
    }

    fn buffered<'turn, 'step, 'a, 'w, S: slot::Shape, T: num::raw::Word>(
        self: Pin<&mut Self>,
        mut selected: serve::Selected<
            '_,
            serve::TaskBuffered<'d, Self::Schema, conn::Id<'d, ID>>,
            S,
            T,
        >,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>>
    where
        L: deadline::Mode<'d, ID>,
    {
        let live = selected.get_mut();
        let message = ready::coordinates(live);
        let outcome = match live.head.body.poll(body::DEFAULT_BUILD_STEP_BUDGET) {
            Poll::Pending => Ok(Poll::Pending),
            Poll::Ready(part) => finish::buffered::<Self::Schema, _>(selected.withdraw(), part),
        };
        ready::parked::<OP, Self, ID, W, L>(self, input, scope, message, outcome, native)
    }

    fn resume<
        'turn,
        'step,
        'a,
        'w,
        const BUILD: bool,
        B: admit::Extent,
        Frame,
        E,
        Work,
        Done,
        S: slot::Shape,
        T: num::raw::Word,
    >(
        self: Pin<&mut Self>,
        mut selected: serve::Selected<'_, Work::Value, S, T>,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        mut scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>>
    where
        L: deadline::Mode<'d, ID>,
        E: From<ingress::Error>,
        wire::Failure: From<E>,
        Work: slot::Path<S, Value = serve::TaskInput<'d, Self::Schema, conn::Id<'d, ID>, B, Frame>>,
        Done: serve::Finish<'d, Self::Schema, conn::Id<'d, ID>, S, T>,
    {
        let message = ready::coordinates(selected.get_mut());
        let outcome =
            resume::poll::<BUILD, Self::Schema, ID, B, Frame, E, Self, W, L, Work, Done, S, T>(
                selected,
                progress,
                input,
                &mut scope,
                message.exchange,
            );
        let super::RequestScope { turn, life } = scope;
        let started = match outcome {
            Err(reason) => {
                turn.writer.output.reason = Some(reason);
                None
            }
            Ok(ControlFlow::Break(work)) => return native.idle(turn, work, input, life, None),
            Ok(ControlFlow::Continue((consumed, request))) => {
                ready::install::<OP, true, Self, ID, W, L>(
                    self, turn, life, input, message, consumed, request,
                )
            }
        };
        native.idle(turn, false, input, life, started)
    }

    fn discard<
        'turn,
        'step,
        'a,
        'w,
        B: admit::Extent,
        Frame,
        E,
        S: slot::Shape,
        T: num::raw::Word,
    >(
        self: Pin<&mut Self>,
        mut selected: serve::DiscardInput<'_, 'd, Self::Schema, conn::Id<'d, ID>, B, Frame, S, T>,
        progress: Result<Option<Complete>, E>,
        input: &mut crate::Cursor<'_, '_>,
        scope: session::Scope<'_, '_, 'd, Self, ID, W, L>,
        native: session::Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>,
    ) -> session::Step<'turn, 'd, session::Ready<'step, 'turn, 'a, 'w, 'd, Self, ID, W, L>>
    where
        L: deadline::Mode<'d, ID>,
        wire::Failure: From<E>,
        Self::Schema: route::Own<'d, Codec = ()>,
    {
        let turn = &mut *scope.turn;
        let life = &mut *scope.life;
        let complete = match progress {
            Err(error) => {
                let error = wire::Failure::from(error);
                serve::Input::cancel(selected.withdraw(), life);
                life.diagnostic(&error);
                turn.writer.output.reason = Some(error.reason());
                return native.idle(turn, None, input, life, None);
            }
            Ok(complete) => complete,
        };
        turn.progress.body = deadline::Body::Progress;
        if complete.is_none() {
            input.consume_max(usize::MAX);
        }
        let exchange = selected.get_mut().prefix;
        drop(life.body(exchange));
        let Some(complete) = complete else {
            return native.idle(turn, None, input, life, None);
        };
        discard::finish::<OP, Self, ID, W, L, B, Frame, S, T>(
            self, selected, scope, input, complete, native,
        )
    }
}
