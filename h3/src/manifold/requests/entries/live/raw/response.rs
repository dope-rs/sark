use std::{mem::MaybeUninit, ops::ControlFlow, pin, ptr};

use dope_quic::{conn::id, stream, wire::stream::Id};
use o3::{buffer::hold, mem::slot};
use sark_core::{
    deadline::timeline,
    life::{self, exchange},
    manifold::task::response,
};
use sark_http::{
    field::metadata::section::rules,
    payload::{
        fixed,
        response::{Method, Response, dispatch, status::Code},
    },
};

use super::{Reply, Selected, vacant};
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
        },
    },
};

unsafe fn take_pending<'a, T>(pending: *mut task::Pending) -> slot::Occupied<'a, T> {
    unsafe {
        pending.write(task::Pending::Body);
        vacant(pending.cast::<u8>()).assume_init()
    }
}

// Response/Chunk tags name the exact resident payload. The three empty tags may
// also be held in the caller's one-byte local; they never project a payload.
pub(super) unsafe fn discard_pending<
    'd,
    M: dope_quic::stream::release::Mode,
    P: sark_http::field::metadata::section::rules::Policy,
>(
    pending: *mut task::Pending,
    conn: &mut conn::Connection<'d, P>,
    id: requests::Id,
) {
    match unsafe { pending.read() } {
        task::Pending::Response(()) => {
            let owner: slot::Occupied<'_, encoder::Pending<'d, M>> =
                unsafe { take_pending(pending) };
            encoder::Pending::discard(owner, conn, id);
        }
        task::Pending::Chunk(()) => {
            let owner: slot::Occupied<'_, replies::Plan<dispatch::chunk::Chunk<'d>>> =
                unsafe { take_pending(pending) };
            drop(owner);
        }
        _ => unsafe { pending.write(task::Pending::Body) },
    }
}

impl<'d, A: server::Application<'d, ID>, M: dope_quic::stream::release::Mode, const ID: u8>
    Reply<'_, 'd, A, M, ID>
{
    pub(in crate::manifold) fn respond_fixed<D, V, F, O, E, B, const RECONCILE: bool>(
        self,
        h3: &mut manifold::Session<'d, A::Plan>,
        deadline: &mut E,
        life: &mut O,
        conn: &mut dope_quic::conn::scope::Access<'_, 'd, ID, B, RECONCILE>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: dope::core::driver::schedule::clock::Moment<'d>,
        request: sark_http::request::Id<'d>,
        value: Result<V, F>,
    ) -> bool
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: State<'d>,
        B: stream::Retain<'d>,
        V: dispatch::Response<'d, 'd, D, Stream = dispatch::Never>,
        F: Into<sark_core::route::Reject>,
    {
        let Selected {
            live,
            slot: place,
            field,
        } = self;
        let id = live.id();
        let slot = live.entry;
        let (method, entry) = unsafe {
            (
                ptr::addr_of!((*place).method).read(),
                ptr::addr_of_mut!((*place).entry),
            )
        };
        let flow = exchange::Id::new(handle, id.stream_id());
        let mut cancellation_error = None;
        let closing;
        let prepared = 'prepare: {
            match field {
                super::Output::Active(active) => {
                    closing = false;
                    let pending =
                        unsafe { ptr::addr_of_mut!((*active).pending).cast::<task::Pending>() };
                    let initial: Option<slot::Occupied<'_, encoder::Pending<'d, O::Retention>>> =
                        if matches!(unsafe { pending.read() }, task::Pending::Response(())) {
                            Some(unsafe { take_pending(pending) })
                        } else {
                            None
                        };
                    unsafe {
                        ptr::drop_in_place(ptr::addr_of_mut!((*active).task));
                        super::stop(entry);
                    }
                    if initial.is_some()
                        || !matches!(unsafe { pending.read() }, task::Pending::Future)
                    {
                        drop(value);
                        if let Some(owner) = initial {
                            encoder::Pending::discard(owner, h3.h3_mut(), id);
                        }
                        unsafe { discard_pending::<M, _>(pending, h3.h3_mut(), id) };
                        break 'prepare Err(frame::ErrorCode::Internal);
                    }
                    life.observe(life::Event::TaskPollReady(flow));
                    if cancelled(
                        h3.ingress().cancelled(conn, id.stream_id(), life, handle),
                        &mut cancellation_error,
                    ) {
                        break 'prepare Ok(ControlFlow::Continue(life::Outcome::Cancelled));
                    }
                    if let Err(error) =
                        E::transition(deadline, id, timeline::Transition::ResponseReady, now)
                    {
                        break 'prepare Err(deadline::code(error));
                    }
                    let owner = unsafe { vacant(entry.cast::<u8>()) };
                    let done = match value {
                        Ok(value) => {
                            let writer =
                                encoder::Encoder::resident::<O, id::Handle<id::Driver<'d>, ID>>(
                                    h3.h3_mut(),
                                    id.target(),
                                    method,
                                    owner,
                                    response::State::Complete(life::Outcome::Completed),
                                )
                                .ready(Some(request));
                            <V as dispatch::Response<'d, 'd, D>>::consume(value, writer)
                        }
                        Err(error) => {
                            let writer =
                                encoder::Encoder::resident::<O, id::Handle<id::Driver<'d>, ID>>(
                                    h3.h3_mut(),
                                    id.target(),
                                    method,
                                    owner,
                                    response::State::Complete(life::Outcome::Rejected),
                                )
                                .ready(Some(request));
                            dispatch::Transaction::fixed(
                                writer,
                                sark_core::route::Reject::status(error.into()),
                                (),
                                fixed::Body::new(&[]),
                            )
                        }
                    };
                    let owner = match done {
                        Ok(encoder::Done::Ready { output, source: () }) => output,
                        Ok(encoder::Done::Head { selected, .. })
                        | Ok(encoder::Done::Body { selected, .. }) => match selected {},
                        Err(error) => {
                            break 'prepare Err(failure::response(life, handle, id, error));
                        }
                    };
                    Ok(ControlFlow::Break(owner))
                }
                super::Output::Prepared(response, was_closing) => {
                    closing = was_closing;
                    unsafe { super::stop(entry) };
                    let owner = unsafe {
                        slot::Vacant::new(
                            &mut *response.cast::<MaybeUninit<encoder::Pending<'d, M>>>(),
                        )
                        .assume_init()
                    };
                    drop(value);
                    encoder::Pending::discard(owner, h3.h3_mut(), id);
                    Err(frame::ErrorCode::Internal)
                }
                super::Output::Status(code) => {
                    closing = true;
                    unsafe { super::stop(entry) };
                    drop(value);
                    if cancelled(
                        h3.ingress().cancelled(conn, id.stream_id(), life, handle),
                        &mut cancellation_error,
                    ) {
                        break 'prepare Ok(ControlFlow::Continue(life::Outcome::Cancelled));
                    }
                    let owner = unsafe { vacant(entry.cast::<u8>()) };
                    prepare_status(owner, h3.h3_mut(), id, method, code, life, handle)
                        .map(ControlFlow::Break)
                }
            }
        };
        let outcome = match prepared {
            Ok(ControlFlow::Break(owner)) => {
                match encoder::Pending::send(owner, h3.h3_mut(), id, life, flow) {
                    Ok(ControlFlow::Break(owner)) => {
                        drop(owner.into_uninit());
                        // This owner still names the original root payload.
                        unsafe {
                            entry.cast::<entries::Entry>().write(if closing {
                                entries::Entry::Closing(())
                            } else {
                                entries::Entry::Response(())
                            });
                        }
                        slot.block();
                        return !conn.view().lifecycle().is_closing();
                    }
                    Ok(ControlFlow::Continue(response::State::Complete(outcome))) => Ok(outcome),
                    Ok(ControlFlow::Continue(response::State::Streaming)) => {
                        match E::transition(
                            deadline,
                            id,
                            timeline::Transition::ResponseCommitted,
                            now,
                        ) {
                            Ok(()) => Err(frame::ErrorCode::Internal),
                            Err(error) => Err(deadline::code(error)),
                        }
                    }
                    Err(error) => Err(failure::response(life, handle, id, error)),
                }
            }
            Ok(ControlFlow::Continue(outcome)) => Ok(outcome),
            Err(code) => Err(code),
        };
        finish_response(
            slot,
            h3,
            deadline,
            life,
            conn,
            handle,
            now,
            id,
            closing,
            outcome,
            cancellation_error,
        )
    }

    pub(in crate::manifold) fn poll_response<
        const HEAD: bool,
        const END: bool,
        const FAILED: bool,
        const N: usize,
        O,
        E,
        B,
        const RECONCILE: bool,
    >(
        self,
        h3: &mut manifold::Session<'d, A::Plan>,
        deadline: &mut E,
        mut app: pin::Pin<&mut A>,
        life: &mut O,
        conn: &mut dope_quic::conn::scope::Access<'_, 'd, ID, B, RECONCILE>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: dope::core::driver::schedule::clock::Moment<'d>,
        output: [dispatch::chunk::Chunk<'d>; N],
    ) -> bool
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: dope_quic::stream::release::Mode,
        E: State<'d>,
        B: stream::Retain<'d>,
    {
        let Selected {
            live,
            slot: place,
            field,
        } = self;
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
        let mut local = task::Pending::Body;
        let mut initial = None;
        let task;
        let pending;
        let closing;
        let mut cancellation_error = None;
        let result = 'run: {
            'prepare: {
                match field {
                    super::Output::Active(active) => unsafe {
                        task = Some(ptr::addr_of_mut!((*active).task));
                        pending = ptr::addr_of_mut!((*active).pending).cast::<task::Pending>();
                        closing = false;
                    },
                    super::Output::Prepared(response, was_closing) => unsafe {
                        super::stop(entry);
                        initial = Some(
                            slot::Vacant::new(
                                &mut *response.cast::<MaybeUninit<encoder::Pending<'d, M>>>(),
                            )
                            .assume_init(),
                        );
                        task = None;
                        pending = ptr::from_mut(&mut local);
                        closing = was_closing;
                    },
                    super::Output::Status(code) => {
                        unsafe { super::stop(entry) };
                        drop(output);
                        local = task::Pending::Future;
                        task = None;
                        pending = ptr::from_mut(&mut local);
                        closing = true;
                        if cancelled(
                            h3.ingress().cancelled(conn, id.stream_id(), life, handle),
                            &mut cancellation_error,
                        ) {
                            break 'run Ok(ControlFlow::Continue(life::Outcome::Cancelled));
                        }
                        let owner = unsafe { vacant(entry.cast::<u8>()) };
                        initial = Some(
                            match prepare_status(owner, h3.h3_mut(), id, method, code, life, handle)
                            {
                                Ok(owner) => owner,
                                Err(code) => break 'run Err(code),
                            },
                        );
                        break 'prepare;
                    }
                }
                if task.is_some()
                    && matches!(unsafe { pending.read() }, task::Pending::Response(()))
                {
                    initial = Some(unsafe { take_pending(pending) });
                }
                if END || N != 0 {
                    let expected = initial.is_none()
                        && matches!(unsafe { pending.read() }, task::Pending::Body);
                    if let Some(owner) = initial.take() {
                        encoder::Pending::discard(owner, h3.h3_mut(), id);
                    }
                    unsafe { discard_pending::<M, _>(pending, h3.h3_mut(), id) };
                    if !expected {
                        if END {
                            unsafe { pending.write(task::Pending::End) };
                        }
                        break 'run Err(frame::ErrorCode::Internal);
                    }
                    if END {
                        unsafe { pending.write(task::Pending::End) };
                    }
                }
                if cancelled(
                    h3.ingress().cancelled(conn, id.stream_id(), life, handle),
                    &mut cancellation_error,
                ) {
                    break 'run Ok(ControlFlow::Continue(life::Outcome::Cancelled));
                }
                if HEAD {
                    let Some(task) = task else {
                        break 'run Err(frame::ErrorCode::Internal);
                    };
                    if !matches!(unsafe { pending.read() }, task::Pending::Future) {
                        break 'run Err(frame::ErrorCode::Internal);
                    }
                    unsafe { pending.write(task::Pending::Body) };
                    life.observe(life::Event::TaskPollReady(flow));
                    if let Err(error) =
                        E::transition(deadline, id, timeline::Transition::ResponseReady, now)
                    {
                        break 'run Err(deadline::code(error));
                    }
                    let owner = unsafe { vacant(pending.cast::<u8>()) };
                    let destination = encoder::Encoder::resident::<O, id::Handle<id::Driver<'d>, ID>>(
                        h3.h3_mut(),
                        id.target(),
                        method,
                        owner,
                        response::State::Complete(life::Outcome::Completed),
                    );
                    match server::Application::consume_head(
                        app.as_mut(),
                        unsafe { &*task },
                        destination,
                    ) {
                        response::Access::Ready(Ok(owner)) => initial = Some(owner),
                        response::Access::Ready(Err(error)) => {
                            break 'run Err(failure::response(life, handle, id, error));
                        }
                        response::Access::Absent | response::Access::Active => {
                            break 'run Err(frame::ErrorCode::Internal);
                        }
                    }
                }
                if FAILED {
                    break 'run Err(frame::ErrorCode::Internal);
                }
                for body in output {
                    let plan = match replies::try_data(body) {
                        Ok(plan) => plan,
                        Err((cause, body)) => {
                            let code = failure::response(life, handle, id, cause);
                            drop(body);
                            break 'run Err(code);
                        }
                    };
                    unsafe {
                        pending
                            .cast::<task::Storage<'d, M>>()
                            .write(task::Pending::Chunk(plan))
                    };
                }
            }
            let charge = if let Some(owner) = initial.take() {
                match encoder::Pending::send(owner, h3.h3_mut(), id, life, flow) {
                    Ok(ControlFlow::Break(owner)) => {
                        drop(owner.into_uninit());
                        // The send returned the same initialized payload. Publish
                        // its existing parent tag without moving the response.
                        unsafe {
                            if task.is_some() {
                                pending.write(task::Pending::Response(()));
                            } else {
                                entry.cast::<entries::Entry>().write(if closing {
                                    entries::Entry::Closing(())
                                } else {
                                    entries::Entry::Response(())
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
                            deadline,
                            id,
                            timeline::Transition::ResponseCommitted,
                            now,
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
                match unsafe { &mut *pending.cast::<task::Storage<'d, M>>() } {
                    task::Pending::Chunk(value) => {
                        let value = ptr::from_mut(value).cast::<MaybeUninit<_>>();
                        let owner = unsafe {
                            pending.write(task::Pending::Body);
                            slot::Vacant::new(&mut *value).assume_init()
                        };
                        let sent = if O::STREAM_CHARGE {
                            h3.h3_mut()
                                .reply()
                                .send_chunk::<hold::evidence::On>(id.target(), owner)
                                .map(Some)
                        } else {
                            h3.h3_mut()
                                .reply()
                                .send_chunk::<hold::evidence::Off>(id.target(), owner)
                                .map(|_| None)
                        };
                        match sent {
                            Ok(charge) => charge,
                            Err((error, owner)) if h3.h3().queues.is_pressure(&error) => {
                                unsafe {
                                    pending
                                        .cast::<task::Storage<'d, M>>()
                                        .write(task::Pending::Chunk(owner.into_inner()));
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
                    task::Pending::End => match h3.h3_mut().reply().finish(id.target()) {
                        Ok(charge) => Some(charge),
                        Err(error) if h3.h3().queues.is_pressure(&error) => {
                            break 'run Ok(ControlFlow::Break(()));
                        }
                        Err(error) => break 'run Err(failure::response(life, handle, id, error)),
                    },
                    _ => {
                        break 'run Err(frame::ErrorCode::Internal);
                    }
                }
            };
            if let Some(charge) = charge {
                use sark_http::owner::{self, cause};
                sark_core::life::owners::Projection::new(life).apply(owner::Effect::new(
                    flow,
                    charge,
                    owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
                ));
            }
            if matches!(unsafe { pending.read() }, task::Pending::End) {
                break 'run Ok(ControlFlow::Continue(life::Outcome::Completed));
            }
            let Some(task) = task else {
                break 'run Err(frame::ErrorCode::Internal);
            };
            break 'run match server::Application::resume(app.as_mut(), unsafe { &*task }) {
                response::Access::Ready(()) | response::Access::Active => {
                    Ok(ControlFlow::Break(()))
                }
                response::Access::Absent => Err(frame::ErrorCode::Internal),
            };
        };
        let outcome = match result {
            Ok(ControlFlow::Break(())) => {
                if task.is_some()
                    && matches!(
                        unsafe { pending.read() },
                        task::Pending::Future | task::Pending::Body
                    )
                {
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
            server::task::cancel_task::<A, _, _, ID>(
                unsafe { task.read() },
                unsafe { pending.read() },
                app.as_mut(),
                life,
                flow,
            );
        }
        unsafe { super::stop(entry) };
        if let Some(owner) = initial.take() {
            encoder::Pending::discard(owner, h3.h3_mut(), id);
        }
        unsafe { discard_pending::<M, _>(pending, h3.h3_mut(), id) };
        finish_response(
            slot,
            h3,
            deadline,
            life,
            conn,
            handle,
            now,
            id,
            closing,
            outcome,
            cancellation_error,
        )
    }
}

fn cancelled(result: Result<bool, manifold::Error>, failure: &mut Option<manifold::Error>) -> bool {
    match result {
        Ok(cancelled) => cancelled,
        Err(error) => {
            *failure = Some(error);
            true
        }
    }
}

fn prepare_status<'s, 'd, M, P, O, const ID: u8>(
    owner: slot::Vacant<'s, encoder::Pending<'d, M>>,
    conn: &mut conn::Connection<'d, P>,
    id: requests::Id,
    method: Method,
    code: Code,
    life: &mut O,
    handle: id::Handle<id::Driver<'d>, ID>,
) -> Result<slot::Occupied<'s, encoder::Pending<'d, M>>, frame::ErrorCode>
where
    M: dope_quic::stream::release::Mode,
    P: rules::Policy,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
{
    let writer = encoder::Encoder::resident::<O, id::Handle<id::Driver<'d>, ID>>(
        conn,
        id.target(),
        method,
        owner,
        response::State::Complete(life::Outcome::Rejected),
    )
    .ready(None);
    match <_ as dispatch::Response<'d, 'd>>::consume(Response::new(code), writer) {
        Ok(encoder::Done::Ready { output, source: () }) => Ok(output),
        Ok(encoder::Done::Head { selected, .. }) | Ok(encoder::Done::Body { selected, .. }) => {
            match selected {}
        }
        Err(error) => Err(failure::response(life, handle, id, error)),
    }
}

fn finish_response<'d, A, M, O, E, B, const ID: u8, const RECONCILE: bool>(
    slot: entries::State<'_, 'd, A, M, ID>,
    h3: &mut manifold::Session<'d, A::Plan>,
    deadline: &mut E,
    life: &mut O,
    conn: &mut dope_quic::conn::scope::Access<'_, 'd, ID, B, RECONCILE>,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: dope::core::driver::schedule::clock::Moment<'d>,
    id: requests::Id,
    closing: bool,
    outcome: Result<life::Outcome, frame::ErrorCode>,
    cancellation_error: Option<manifold::Error>,
) -> bool
where
    A: server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    E: State<'d>,
    B: stream::Retain<'d>,
{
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
    if let Some(error) = cancellation_error {
        if let Err(discard) = session::discard_response(h3, life, handle, id.stream_id()) {
            manifold::close_connection_scoped(conn, discard.error_code());
        }
        manifold::close_connection_scoped(conn, error.code());
        return false;
    }
    !conn.view().lifecycle().is_closing()
}
