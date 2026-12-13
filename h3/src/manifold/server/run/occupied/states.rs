use crate::{
    frame::ErrorCode,
    manifold::{
        self, Phase, requests,
        server::{
            self,
            lane::Plan,
            rotation, run,
            task::ingress::{self, head},
        },
    },
};
use dope::core::driver::schedule::{clock, ready};
use dope_quic::{conn::scope, stream::Retain, wire::stream};
use o3::mem::slot;
use sark_core::{
    body,
    life::{self, Event, Outcome, exchange},
    manifold::{
        deadline::timeline::Transition,
        stream::Boundary,
        task::response::{self, State::Complete},
    },
};
use std::{
    mem::{self, MaybeUninit},
    ops::ControlFlow,
    pin::Pin,
};

/// Allocation-free state of one resident HTTP/3 request.
#[repr(u8)]
pub(in crate::manifold) enum Entry<I = (), C = (), D = (), T = (), R = (), B = ()> {
    Reserved,
    Incoming(I),
    Responding(C),
    Duplex(D),
    Active(T),
    Streaming(T),
    Initial(R, T),
    Chunk(B, T),
    FinalChunk(B, T),
    Finishing,
    Response(R),
    Closing(R),
    Stopped,
}

impl<I, C, D, T, R, B> Entry<I, C, D, T, R, B> {
    pub(in crate::manifold) const fn phase(&self) -> Phase {
        match self {
            Self::Reserved => Phase::Reserved,
            Self::Incoming(_) => Phase::Incoming,
            Self::Responding(_) | Self::Response(_) | Self::Closing(_) => Phase::Responding,
            Self::Duplex(_) => Phase::Duplex,
            Self::Active(_)
            | Self::Streaming(_)
            | Self::Initial(..)
            | Self::Chunk(..)
            | Self::FinalChunk(..)
            | Self::Finishing => Phase::Active,
            Self::Stopped => Phase::Stopped,
        }
    }

    pub(in crate::manifold::server::run) fn take(&mut self) -> Self {
        mem::replace(self, Self::Stopped)
    }

    pub(in crate::manifold::server::run) fn incoming(&mut self) -> I {
        let Self::Incoming(input) = self.take() else {
            unreachable!("incoming");
        };
        input
    }

    pub(in crate::manifold::server::run) fn chunk(value: B, task: T, boundary: Boundary) -> Self {
        match boundary {
            Boundary::More => Self::Chunk(value, task),
            Boundary::End => Self::FinalChunk(value, task),
        }
    }

    pub(super) fn release<'d, A, O, K, const ID: u8>(
        self,
        app: Pin<&mut A>,
        life: &mut O,
        flow: exchange::Id<K, stream::Id>,
    ) -> Option<R>
    where
        A: run::Application<'d, ID, Task = T>,
        O: life::Mode<K, stream::Id>,
        K: Copy,
    {
        match self {
            Self::Active(task) => {
                let _ = A::discard_task(app, task);
                life.observe(Event::TaskCancelled(flow));
            }
            Self::Streaming(task) => {
                let _ = A::discard_task(app, task);
            }
            Self::Initial(initial, task) => {
                let _ = A::discard_task(app, task);
                return Some(initial);
            }
            Self::Chunk(chunk, task) | Self::FinalChunk(chunk, task) => {
                let _ = A::discard_task(app, task);
                drop(chunk);
            }
            Self::Response(initial) | Self::Closing(initial) => return Some(initial),
            Self::Finishing => return None,
            Self::Reserved
            | Self::Incoming(_)
            | Self::Responding(_)
            | Self::Duplex(_)
            | Self::Stopped => unreachable!("release"),
        }
        None
    }
}

impl Entry {
    pub(in crate::manifold) fn drive<'scope, 'd, X, L, const ID: u8>(
        state: &mut server::Session<'d, X::App, ID, L, X::Timers, X::Retention>,
        mut app: Pin<&mut X::App>,
        life: &mut X::Mode,
        conn: &mut scope::Access<'scope, 'd, ID, X::Recv>,
        handle: X::Conn,
        now: clock::Moment<'d>,
        parent: ready::Target<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        X: Plan<'d, ID>,
        L: rotation::Policy<'d>,
        X::Recv: Retain<'d>,
    {
        use crate::manifold::server::run::{Application, body::send_chunk};

        let step = state.requests.account.enter(|entries, mut ledger| {
            let Some(mut live) = entries.front::<false>() else {
                return ControlFlow::Continue(None);
            };
            let mut native =
                head::bind::<X, ID, _>(&mut state.h3, &state.clock, life, conn, handle, now);
            let id = live.id();
            let flush = 'poll: {
                match &mut live.entry {
                    Entry::Duplex(duplex) => {
                        break 'poll duplex.step(id, &mut native).apply(live, id, &mut native);
                    }
                    Entry::Response(reply) | Entry::Closing(reply) => {
                        let cancel = ingress::cancelled(&mut native, id);
                        let outcome = if matches!(cancel, Ok(false)) {
                            match native.send(reply, id) {
                                Ok(ControlFlow::Break(())) => {
                                    live.queue::<true, false>();
                                    break 'poll native.flow();
                                }
                                Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
                                Ok(ControlFlow::Continue(response::State::Streaming)) => {
                                    Err(ErrorCode::Internal)
                                }
                                Err(code) => Err(code),
                            }
                        } else {
                            Ok(Outcome::Cancelled)
                        };
                        let closing = matches!(live.entry, Entry::Closing(_));
                        live.entry = Entry::Stopped;
                        break 'poll live.finish(&mut native, id, closing, outcome, cancel.err());
                    }
                    Entry::Initial(initial, _) => {
                        let cancel = ingress::cancelled(&mut native, id);
                        let sent = if matches!(cancel, Ok(false)) {
                            match native.send(initial, id) {
                                Ok(ControlFlow::Break(())) => {
                                    live.queue::<true, false>();
                                    break 'poll native.flow();
                                }
                                Ok(ControlFlow::Continue(state)) => Ok(state),
                                Err(code) => Err(code),
                            }
                        } else {
                            Ok(Complete(Outcome::Cancelled))
                        };
                        let Entry::Initial(initial, task) = live.entry.take() else {
                            unreachable!("initial");
                        };
                        let outcome = match sent {
                            Ok(Complete(outcome)) => Ok(outcome),
                            Ok(response::State::Streaming) => {
                                if X::App::resume(app.as_mut(), &task).is_continue() {
                                    live.row
                                        .transition(Transition::ResponseCommitted, native.now);
                                    live.entry = Entry::Streaming(task);
                                    live.idle();
                                    break 'poll native.flow();
                                }
                                Err(ErrorCode::Internal)
                            }
                            Err(code) => Err(code),
                        };
                        let _ = X::App::discard_task(app.as_mut(), task);
                        drop(initial);
                        break 'poll live.finish(&mut native, id, false, outcome, cancel.err());
                    }
                    Entry::Finishing => {
                        break 'poll live.end_body::<true, _>(id, true, &mut native);
                    }
                    Entry::Reserved | Entry::Stopped => {
                        manifold::close_connection_scoped(native.conn, ErrorCode::Internal);
                        break 'poll ControlFlow::Break(());
                    }
                    Entry::Incoming(_)
                    | Entry::Responding(_)
                    | Entry::Active(_)
                    | Entry::Streaming(_)
                    | Entry::Chunk(..)
                    | Entry::FinalChunk(..) => {}
                }
                let (value, task, boundary) = match live.entry.take() {
                    Entry::Incoming(input) => {
                        let receiver = run::Receiver::take(live, input);
                        return X::App::poll_input(
                            app.as_mut(),
                            receiver,
                            &mut ledger,
                            &mut native,
                            body::DEFAULT_BUILD_STEP_BUDGET,
                            parent,
                        )
                        .map_break(ControlFlow::Break);
                    }
                    Entry::Responding(code) => {
                        let cancel = ingress::cancelled(&mut native, id);
                        if !matches!(cancel, Ok(false)) {
                            break 'poll live.finish(
                                &mut native,
                                id,
                                true,
                                Ok(Outcome::Cancelled),
                                cancel.err(),
                            );
                        }
                        let mut output = MaybeUninit::uninit();
                        let slot = slot::Vacant::new(&mut output);
                        break 'poll match native.status(slot, id, live.method, code) {
                            Ok(initial) => live.send_reply(id, initial, true, &mut native),
                            Err(code) => live.finish(&mut native, id, true, Err(code), None),
                        };
                    }
                    active @ (Entry::Active(_) | Entry::Streaming(_)) => {
                        let cancel = ingress::cancelled(&mut native, id);
                        let outcome = if matches!(cancel, Ok(false)) {
                            Err(ErrorCode::Internal)
                        } else {
                            Ok(Outcome::Cancelled)
                        };
                        let flow = exchange::Id::new(native.handle, id.stream_id());
                        drop(active.release(app.as_mut(), native.life, flow));
                        break 'poll live.finish(&mut native, id, false, outcome, cancel.err());
                    }
                    Entry::Chunk(value, task) => (value, task, Boundary::More),
                    Entry::FinalChunk(value, task) => (value, task, Boundary::End),
                    _ => unreachable!("entry"),
                };
                let cancel = ingress::cancelled(&mut native, id);
                if !matches!(cancel, Ok(false)) {
                    let _ = X::App::discard_task(app.as_mut(), task);
                    drop(value);
                    break 'poll live.finish(
                        &mut native,
                        id,
                        false,
                        Ok(Outcome::Cancelled),
                        cancel.err(),
                    );
                }
                let outcome = match send_chunk(
                    native.h3.h3_mut(),
                    native.life,
                    handle,
                    id,
                    (value, boundary),
                ) {
                    Ok(ControlFlow::Break((value, boundary))) => {
                        live.entry = Entry::chunk(value, task, boundary);
                        live.queue::<true, false>();
                        break 'poll native.flow();
                    }
                    Err(code) => {
                        let _ = X::App::discard_task(app.as_mut(), task);
                        Err(code)
                    }
                    Ok(ControlFlow::Continue(())) if boundary == Boundary::End => {
                        if X::App::discard_task(app.as_mut(), task).is_continue() {
                            Ok(Outcome::Completed)
                        } else {
                            Err(ErrorCode::Internal)
                        }
                    }
                    Ok(ControlFlow::Continue(())) => {
                        if X::App::resume(app.as_mut(), &task).is_continue() {
                            live.entry = Entry::Streaming(task);
                            live.idle();
                            break 'poll native.flow();
                        }
                        let _ = X::App::discard_task(app.as_mut(), task);
                        Err(ErrorCode::Internal)
                    }
                };
                live.finish(&mut native, id, false, outcome, None)
            };
            ControlFlow::Break(flush)
        });
        let flush = match step {
            ControlFlow::Continue(input) => return ControlFlow::Continue(input),
            ControlFlow::Break(flush) => flush,
        };
        if flush.is_continue() {
            state.flush_h3(life, conn, handle);
        }
        ControlFlow::Break(())
    }
}
