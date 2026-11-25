use std::{mem::{self, MaybeUninit}, ops::ControlFlow, pin, ptr};

use dope_quic::{conn::id, stream, wire::stream::Id};
use o3::{buffer::hold, mem::slot};
use sark_core::{
    deadline::timeline,
    life::{self, exchange},
    manifold::task::{app, response},
};
use sark_http::payload::response::{Response, dispatch};

use super::{vacant, Reply, Selected};
use crate::{
    conn::{self, io::replies},
    frame,
    manifold::{
        self, encoder,
        owners::Projection,
        requests::{self, entries, task},
        server::{
            self, deadline,
            deadline::state::State,
            failure,
            session::{self, finish},
            task::Output,
        },
    },
};

unsafe fn take_pending<'a, T>(pending: *mut u8) -> slot::Occupied<'a, T> {
    unsafe {
        pending.write(task::BODY);
        vacant(pending).assume_init()
    }
}

// Response/Chunk tags name the exact resident payload. The three empty tags may
// also be held in the caller's one-byte local; they never project a payload.
pub(super) unsafe fn discard_pending<'d, M: dope_quic::stream::release::Mode, P: sark_http::field::metadata::section::rules::Policy>(
    pending: *mut u8,
    conn: &mut conn::Connection<'d, P>,
    id: requests::Id,
) {
    match unsafe { pending.read() } {
        task::RESPONSE => {
            let owner: slot::Occupied<'_, encoder::Pending<'d, M>> = unsafe { take_pending(pending) };
            encoder::Pending::discard(owner, conn, id);
        }
        task::CHUNK => {
            let owner: slot::Occupied<'_, replies::Plan<dispatch::chunk::Chunk<'d>>> =
                unsafe { take_pending(pending) };
            drop(owner);
        }
        _ => unsafe { pending.write(task::BODY) },
    }
}

impl<'d, A: app::Runtime<'d>, M: dope_quic::stream::release::Mode> Reply<'_, 'd, A, M> {
    pub(in crate::manifold) fn poll_response<O, E, B, const ID: u8, const RECONCILE: bool>(
        self,
        h3: &mut manifold::Session<'d, A::Plan>,
        deadline: &mut E,
        mut app: pin::Pin<&mut A>,
        life: &mut O,
        conn: &mut dope_quic::conn::scope::Access<
            '_, ID, B, RECONCILE, o3::buffer::resident::Shared<'d>,
        >,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: dope::core::driver::schedule::clock::Moment<'d>,
        mut output: Output<'d, A::Fixed>,
    ) -> bool
    where
        A: app::Runtime<'d, Target = server::Handle<'d, ID>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: dope_quic::stream::release::Mode,
        E: State<'d>,
        B: stream::Retain<'d>,
    {
        use response::Completion as _;
        let Selected { live, slot: place, field } = self;
        let key = live.entry.key();
        let slot = live.entry;
        let (id, method, entry) = unsafe {
            (
                requests::Id::from_entry(ptr::addr_of!((*place).identity).read(), key),
                ptr::addr_of!((*place).method).read(),
                ptr::addr_of_mut!((*place).entry),
            )
        };
        let flow = exchange::Id::new(handle, id.stream_id());
        let mut local = task::BODY;
        let mut initial = None;
        let (mut task, mut pending, closing) = unsafe {
            match field {
                super::Output::Active(active) => (
                    Some(ptr::addr_of_mut!((*active).task)),
                    ptr::addr_of_mut!((*active).pending).cast::<u8>(),
                    false,
                ),
                super::Output::Prepared(response, closing) => {
                    super::stop(entry);
                    initial = Some(slot::Vacant::new(
                        &mut *response.cast::<MaybeUninit<encoder::Pending<'d, M>>>(),
                    ).assume_init());
                    (None, ptr::from_mut(&mut local), closing)
                }
                super::Output::Status(code) => {
                    super::stop(entry);
                    output = Output::Status(code);
                    local = task::FUTURE;
                    (None, ptr::from_mut(&mut local), true)
                }
            }
        };
        if task.is_some() && unsafe { pending.read() } == task::RESPONSE {
            initial = Some(unsafe { take_pending(pending) });
        }
        let mut cancellation_error = None;
        let result = 'run: {
            match &output {
                Output::Fixed { .. } => {
                    if let Some(task) = task.take() {
                        unsafe {
                            ptr::drop_in_place(task);
                            super::stop(entry);
                        }
                    }
                    if initial.is_some() || unsafe { pending.read() } != task::FUTURE {
                        drop(mem::replace(&mut output, Output::Resume));
                        break 'run Err(frame::ErrorCode::Internal);
                    }
                    local = task::BODY;
                    pending = ptr::from_mut(&mut local);
                    life.observe(life::Event::TaskPollReady(flow));
                }
                Output::Body(body) => {
                    let expected = initial.is_none() && unsafe { pending.read() } == task::BODY;
                    if let Some(owner) = initial.take() {
                        encoder::Pending::discard(owner, h3.h3_mut(), id);
                    }
                    unsafe { discard_pending::<M, _>(pending, h3.h3_mut(), id) };
                    if !expected {
                        if body.is_none() { unsafe { pending.write(task::END) }; }
                        break 'run Err(frame::ErrorCode::Internal);
                    }
                    if body.is_none() {
                        unsafe { pending.cast::<task::Pending<'d, M>>().write(task::Pending::End) };
                    }
                }
                _ => {}
            }
            match h3.ingress().cancelled(conn, id.stream_id(), life, handle) {
                Ok(false) => {}
                Ok(true) => break 'run Ok(ControlFlow::Continue(life::Outcome::Cancelled)),
                Err(error) => {
                    cancellation_error = Some((id, error));
                    break 'run Ok(ControlFlow::Continue(life::Outcome::Cancelled));
                }
            }
            if matches!(output, Output::Head) {
                if task.is_none() || unsafe { pending.read() } != task::FUTURE {
                    break 'run Err(frame::ErrorCode::Internal);
                }
                unsafe { pending.cast::<task::Pending<'d, M>>().write(task::Pending::Body) };
                life.observe(life::Event::TaskPollReady(flow));
            }
            if matches!(output, Output::Fixed { .. } | Output::Head) {
                if let Err(error) = E::transition(deadline, id, timeline::Transition::ResponseReady, now) {
                    break 'run Err(deadline::code(error));
                }
            }
            match mem::replace(&mut output, Output::Resume) {
                Output::Status(code) => {
                    unsafe { super::stop(entry) };
                    let owner = unsafe { vacant(entry.cast::<u8>()) };
                    let writer = encoder::Encoder::resident::<O, id::Handle<id::Driver<'d>, ID>>(
                        h3.h3_mut(), id.target(), method, owner,
                        response::State::Complete(life::Outcome::Rejected),
                    ).ready(None);
                    let done = <_ as dispatch::Response<'d, 'd>>::consume(Response::new(code), writer);
                    initial = Some(match done {
                        Ok(encoder::Done::Ready { output, source: () }) => output,
                        Ok(encoder::Done::Head { selected, .. }) |
                        Ok(encoder::Done::Body { selected, .. }) => match selected {},
                        Err(error) => break 'run Err(failure::response(life, handle, id, error)),
                    });
                }
                Output::Fixed { id: request, value } => {
                    let owner = unsafe { vacant(entry.cast::<u8>()) };
                    let writer = encoder::Encoder::resident::<O, id::Handle<id::Driver<'d>, ID>>(
                        h3.h3_mut(), id.target(), method, owner,
                        response::State::Complete(life::Outcome::Completed),
                    ).ready(Some(request));
                    let (done, outcome) = value.consume(writer);
                    let mut owner = match done {
                        Ok(encoder::Done::Ready { output, source: () }) => output,
                        Ok(encoder::Done::Head { selected, .. }) |
                        Ok(encoder::Done::Body { selected, .. }) => match selected {},
                        Err(error) => break 'run Err(failure::response(life, handle, id, error)),
                    };
                    owner.get_mut().state = response::State::Complete(outcome);
                    initial = Some(owner);
                }
                Output::Head => {
                    let Some(task) = task else { break 'run Err(frame::ErrorCode::Internal); };
                    let owner = unsafe { vacant(pending) };
                    let destination = encoder::Encoder::resident::<O, id::Handle<id::Driver<'d>, ID>>(
                        h3.h3_mut(), id.target(), method, owner,
                        response::State::Complete(life::Outcome::Completed),
                    );
                    match app::Runtime::consume(app.as_mut(), unsafe { &*task }, destination) {
                        response::Access::Ready(Ok(owner)) => initial = Some(owner),
                        response::Access::Ready(Err(error)) => {
                            break 'run Err(failure::response(life, handle, id, error));
                        }
                        response::Access::Absent | response::Access::Active => {
                            break 'run Err(frame::ErrorCode::Internal);
                        }
                    }
                }
                Output::Body(Some(body)) => {
                    let plan = match replies::try_data(body) {
                        Ok(plan) => plan,
                        Err((cause, body)) => {
                            let code = failure::response(life, handle, id, cause);
                            drop(body);
                            break 'run Err(code);
                        }
                    };
                    unsafe { pending.cast::<task::Pending<'d, M>>().write(task::Pending::Chunk(plan)) };
                }
                Output::Resume | Output::Body(None) => {}
                Output::Failed => break 'run Err(frame::ErrorCode::Internal),
            }
            let charge = if let Some(owner) = initial.take() {
                match encoder::Pending::send(owner, h3.h3_mut(), id, life, flow) {
                    Ok(ControlFlow::Break(owner)) => {
                        let response = owner.into_inner();
                        unsafe {
                            if task.is_some() {
                                pending.cast::<task::Pending<'d, M>>().write(task::Pending::Response(response));
                            } else {
                                entry.write(if closing {
                                    entries::Entry::Closing(response)
                                } else {
                                    entries::Entry::Response(response)
                                });
                            }
                        }
                        break 'run Ok(ControlFlow::Break(()));
                    }
                    Ok(ControlFlow::Continue(response::State::Complete(outcome))) => {
                        break 'run Ok(ControlFlow::Continue(outcome));
                    }
                    Ok(ControlFlow::Continue(response::State::Streaming)) => {
                        if let Err(error) = E::transition(
                            deadline, id, timeline::Transition::ResponseCommitted, now,
                        ) {
                            break 'run Err(deadline::code(error));
                        }
                        None
                    }
                    Err(error) => break 'run Err(failure::response(life, handle, id, error)),
                }
            } else {
                // Status and prepared roots produce an initial response or exit.
                // Only Active reaches this branch with a native Pending owner.
                match unsafe { &mut *pending.cast::<task::Pending<'d, M>>() } {
                    task::Pending::Chunk(value) => {
                        let value = ptr::from_mut(value).cast::<MaybeUninit<_>>();
                        let owner = unsafe {
                            pending.write(task::BODY);
                            slot::Vacant::new(&mut *value).assume_init()
                        };
                        let sent = if O::STREAM_CHARGE {
                            h3.h3_mut().reply().send_chunk::<hold::evidence::On>(id.target(), owner)
                                .map(Some)
                        } else {
                            h3.h3_mut().reply().send_chunk::<hold::evidence::Off>(id.target(), owner)
                                .map(|_| None)
                        };
                        match sent {
                            Ok(charge) => charge,
                            Err((error, owner)) if h3.h3().queues.is_pressure(&error) => {
                                unsafe {
                                    pending.cast::<task::Pending<'d, M>>().write(task::Pending::Chunk(owner.into_inner()));
                                }
                                break 'run Ok(ControlFlow::Break(()));
                            }
                            Err((error, owner)) => {
                                let code = failure::response(life, handle, id, error);
                                drop(owner);
                                break 'run Err(code);
                            }
                        }
                    }
                    task::Pending::End => {
                        match h3.h3_mut().reply().finish(id.target()) {
                            Ok(charge) => Some(charge),
                            Err(error) if h3.h3().queues.is_pressure(&error) => {
                                break 'run Ok(ControlFlow::Break(()));
                            }
                            Err(error) => break 'run Err(failure::response(life, handle, id, error)),
                        }
                    }
                    _ => {
                        break 'run Err(frame::ErrorCode::Internal);
                    }
                }
            };
            if let Some(charge) = charge {
                use sark_http::owner::{self, cause};
                sark_core::life::owners::Projection::new(life).apply(owner::Effect::new(
                    flow, charge,
                    owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                ));
            }
            if unsafe { pending.read() } == task::END {
                break 'run Ok(ControlFlow::Continue(life::Outcome::Completed));
            }
            let Some(task) = task else { break 'run Err(frame::ErrorCode::Internal); };
            break 'run match app::Runtime::resume(app.as_mut(), unsafe { &*task }) {
                response::Access::Ready(()) | response::Access::Active => Ok(ControlFlow::Break(())),
                response::Access::Absent => Err(frame::ErrorCode::Internal),
            };
        };
        let outcome = match result {
            Ok(ControlFlow::Break(())) => {
                if task.is_some() && matches!(unsafe { pending.read() }, task::FUTURE | task::BODY) {
                    slot.idle();
                } else {
                    slot.block();
                }
                return !conn.view().lifecycle().is_closing();
            }
            Ok(ControlFlow::Continue(outcome)) => Ok(outcome),
            Err(code) => Err(code),
        };
        if let Some(task) = task {
            server::task::cancel_task(
                unsafe { task.read() }, unsafe { pending.read() }, app.as_mut(), life, flow,
            );
        }
        unsafe { super::stop(entry) };
        if let Some(owner) = initial.take() {
            encoder::Pending::discard(owner, h3.h3_mut(), id);
        }
        unsafe { discard_pending::<M, _>(pending, h3.h3_mut(), id) };
        let finished = slot.get().finished;
        let removed = if closing || finished {
            slot.remove();
            Some(finished)
        } else {
            slot.idle();
            None
        };
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(code) => {
                if let Err(error) = session::discard_response(h3, life, handle, id.stream_id()) {
                    manifold::close_connection_scoped(conn, error.error_code());
                }
                Projection::new(life, handle).reset(conn, id.target(), code);
                life::Outcome::Rejected
            }
        };
        let retired = match removed {
            Some(finished) => finish::removed(h3, deadline, now, conn, id, !finished),
            None => finish::retained(deadline, id, now),
        };
        exchange::Id::new(handle, id.stream_id()).retire(life, outcome);
        if let Err(error) = retired {
            manifold::close_connection_scoped(conn, error.code());
        }
        if let Some((id, error)) = cancellation_error {
            if let Err(discard) = session::discard_response(h3, life, handle, id.stream_id()) {
                manifold::close_connection_scoped(conn, discard.error_code());
            }
            manifold::close_connection_scoped(conn, error.code());
            return false;
        }
        !conn.view().lifecycle().is_closing()
    }
}
