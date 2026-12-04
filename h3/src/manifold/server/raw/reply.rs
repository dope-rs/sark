use crate::{
    frame::ErrorCode,
    manifold::{
        self,
        encoder::{Encoder, Pending},
        server::{
            self,
            deadline::state,
            failure, rotation,
            task::{flow, ingress::head, pending},
        },
    },
};
use dope::core::{
    driver::{
        self,
        schedule::{app::step, clock, ready},
    },
    executor::task::{Fiber, storage::fixed::schedule},
};
use dope_quic::{
    conn::id,
    runtime::mux::{auth, router},
    stream::{Retain, release},
    wire::stream,
};
use sark_core::{
    deadline::timeline::Transition,
    life::{self, Event, Outcome},
    manifold::task::response::State::Complete,
};
use sark_http::{payload::response::dispatch, request::Id};
use std::{convert::Infallible, ops::ControlFlow, ptr, task::Poll};

pub trait Reply<'d, R, const STREAM: bool, const ID: u8>: server::raw::Application<'d, ID> {
    fn poll<'plane, 'turn, 'scope, V, F, Case, O, L, E, B, Auth, const N: usize>(
        selected: schedule::raw::Item<
            'plane,
            'turn,
            'd,
            Self::Queued,
            server::Handle<'d, ID>,
            server::Handle<'d, ID>,
            Case,
        >,
        driver: &mut driver::Local<'d>,
        quota: [&mut u32; N],
        conns: router::Set<
            'scope,
            'd,
            Auth,
            server::Session<'d, Self, ID, L, E, O::Retention>,
            ID,
            B,
        >,
        life: &mut O,
        build: bool,
        parent: ready::Target<'d>,
        now: clock::Moment<'d>,
    ) -> step::Flow
    where
        F: Fiber<'d, Output = V>,
        V: dispatch::Response<'d, 'd, R, Infallible>,
        Case: Copy
            + schedule::raw::Variant<Self::Queued, Value = schedule::raw::Future<Case, F, Id<'d>>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: state::State<'d>,
        B: Retain<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        const {
            assert!(N <= 1);
        }
        let (mut selected, mut context, permit) = selected.into_parts(driver);
        let output = {
            let mut value = selected.parts_mut().0.value();
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            unsafe { context.admitted(permit).invoke(future).0 }
        };
        let value = match output {
            Poll::Pending => {
                let requeue = context.take_requeue();
                drop(context);
                return pending::<true, _, _, _, ID>(selected, requeue, life, build, parent);
            }
            Poll::Ready(value) => value,
        };
        let request = selected.parts_mut().0.value().as_ref().get_ref().id;
        let queue = selected.parts_mut().0.owners();
        let target = if STREAM {
            let mut state = selected.into_parts().0;
            let target = *state.target();
            let vacant = unsafe { state.clear() };
            let _ = context.take_requeue();
            drop(context);
            drop(vacant.idle());
            target
        } else {
            let _ = context.take_requeue();
            drop(context);
            selected.into_parts().0.discard()
        };
        for rest in quota {
            *rest += 1;
        }
        if build {
            parent.wake();
        }
        match conns.run(target.connection(), |access| {
            let (state, mut conn) = match access {
                Ok(access) => access,
                Err(_) => {
                    let flow = flow(queue, build);
                    drop(value);
                    return Err(flow);
                }
            };
            let handle = target.connection();
            let flush = match state.requests.entries.entry(target.request()) {
                Ok(reply) => {
                    let mut native = head::Head {
                        h3: &mut state.h3,
                        deadline: &mut state.deadline,
                        life,
                        conn: &mut conn,
                        handle,
                        now,
                    };
                    let mut selected = reply;
                    'reply: {
                        let value = value;
                        use life::exchange::Id;
                        let id = selected.id();
                        let place = ptr::from_mut(selected.entry.get_mut());
                        let slot = selected;
                        let entry = unsafe { ptr::addr_of_mut!((*place).entry) };
                        let flow = Id::new(native.handle, id.stream_id());
                        let closing;
                        let prepared = 'prepare: {
                            match unsafe { &mut *entry } {
                                server::raw::Entry::Active(task) => {
                                    closing = false;
                                    let task = unsafe { ptr::from_mut(task).read() };
                                    unsafe { server::raw::stop(entry) };
                                    drop(task);
                                    native.life.observe(Event::TaskPollReady(flow));
                                    let cancel = native.h3.ingress().cancelled(
                                        native.conn,
                                        id.stream_id(),
                                        native.life,
                                        native.handle,
                                    );
                                    if !matches!(cancel, Ok(false)) {
                                        break 'reply slot.finish(
                                            &mut native,
                                            id,
                                            closing,
                                            Ok(Outcome::Cancelled),
                                            cancel.err(),
                                        );
                                    }
                                    if let Err(error) = E::transition(
                                        native.deadline,
                                        id,
                                        Transition::ResponseReady,
                                        native.now,
                                    ) {
                                        break 'prepare Err(error.code());
                                    }
                                    let method = unsafe { ptr::addr_of!((*place).method).read() };
                                    let owner = unsafe { server::raw::vacant(entry.cast::<u8>()) };
                                    let writer = Encoder::new::<O, id::Handle<id::Driver<'d>, ID>>(
                                        native.h3.h3_mut(),
                                        id.target(),
                                        method,
                                        owner,
                                        Complete(Outcome::Completed),
                                    );
                                    let reply = match writer.consume::<R, V, ()>(request, value, ())
                                    {
                                        Ok((reply, _)) => reply,
                                        Err(error) => {
                                            break 'prepare Err(failure::response(
                                                native.life,
                                                native.handle,
                                                id,
                                                error,
                                            ));
                                        }
                                    };
                                    Ok(reply)
                                }
                                current @ (server::raw::Entry::Response(_)
                                | server::raw::Entry::Closing(_)) => {
                                    closing = matches!(current, server::raw::Entry::Closing(_));
                                    unsafe { server::raw::stop(entry) };
                                    let owner = unsafe {
                                        server::raw::vacant::<Pending<'d, O::Retention>>(
                                            entry.cast::<u8>(),
                                        )
                                        .assume_init()
                                    };
                                    drop(value);
                                    Pending::discard(owner, native.h3.h3_mut(), id);
                                    Err(ErrorCode::Internal)
                                }
                                server::raw::Entry::Responding(code) => {
                                    let code = *code;
                                    closing = true;
                                    unsafe { server::raw::stop(entry) };
                                    drop(value);
                                    let cancel = native.h3.ingress().cancelled(
                                        native.conn,
                                        id.stream_id(),
                                        native.life,
                                        native.handle,
                                    );
                                    if !matches!(cancel, Ok(false)) {
                                        break 'reply slot.finish(
                                            &mut native,
                                            id,
                                            closing,
                                            Ok(Outcome::Cancelled),
                                            cancel.err(),
                                        );
                                    }
                                    let method = unsafe { ptr::addr_of!((*place).method).read() };
                                    let owner = unsafe { server::raw::vacant(entry.cast::<u8>()) };
                                    native.status(owner, id, method, code)
                                }
                                _ => break 'reply ControlFlow::Break(()),
                            }
                        };
                        match prepared {
                            Ok(owner) => unsafe {
                                slot.send_reply::<true, _, _, _>(
                                    entry.cast(),
                                    id,
                                    owner,
                                    closing,
                                    &mut native,
                                )
                            },
                            Err(code) => slot.finish(&mut native, id, closing, Err(code), None),
                        }
                    }
                }
                Err(error) => {
                    manifold::close_connection_scoped(&mut conn, error.code());
                    drop(value);
                    ControlFlow::Break(())
                }
            };
            if flush.is_continue() {
                state.flush_h3(life, &mut conn, handle);
            }
            let active = state.has_work();
            let due = state.deadline();
            conn.set_ready(active);
            conn.set_deadline(due);
            Ok(())
        }) {
            Ok(()) => flow(queue, build),
            Err(flow) => flow,
        }
    }
}

impl<'d, A: server::raw::Application<'d, ID>, R, const STREAM: bool, const ID: u8>
    Reply<'d, R, STREAM, ID> for A
{
}
