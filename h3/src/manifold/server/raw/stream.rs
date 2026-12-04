use crate::manifold::{
    self,
    encoder::Encoder,
    server::{
        self,
        deadline::state,
        failure, rotation,
        task::{flow, ingress::head, pending},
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
    manifold::task::{self, response::State::Complete},
};
use sark_http::{payload::response::dispatch, request::Id};
use std::{convert::Infallible, ops::ControlFlow, ptr, task::Poll};

pub trait Stream<'d, R, const ID: u8>: server::raw::Application<'d, ID> {
    fn poll<'plane, 'turn, 'scope, V, F, Case, Tag, O, L, E, B, Auth, const N: usize>(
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
        body_tag: Tag,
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
        Tag: Copy + schedule::raw::Variant<Self::Queued, Value = task::Body<Tag, V::Stream>>,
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
        let mut selected = selected.into_parts().0;
        let target = *selected.target();
        let empty = unsafe { selected.clear() };
        let _ = context.take_requeue();
        drop(context);
        let mut entry = empty.idle();
        if build {
            parent.wake();
        }
        match conns.run(target.connection(), |access| {
            let (state, mut conn) = match access {
                Ok(access) => access,
                Err(_) => {
                    let flow = flow(queue, build);
                    drop(value);
                    drop(entry);
                    for rest in quota {
                        *rest += 1;
                    }
                    return Err(flow);
                }
            };
            let handle = target.connection();
            let flush = match state.requests.entries.entry(target.request()) {
                Ok(root) => {
                    let mut native = head::Head {
                        h3: &mut state.h3,
                        deadline: &mut state.deadline,
                        life,
                        conn: &mut conn,
                        handle,
                        now,
                    };
                    let mut selected = root;
                    'reply: {
                        use life::exchange::Id;
                        let id = selected.id();
                        let place = ptr::from_mut(selected.entry.get_mut());
                        let root = unsafe { ptr::addr_of_mut!((*place).entry) };
                        let task = match unsafe { &mut *root } {
                            server::raw::Entry::Active(task) => unsafe {
                                ptr::from_mut(task).read()
                            },
                            _ => {
                                drop(value);
                                drop(entry);
                                for rest in quota {
                                    *rest += 1;
                                }
                                break 'reply ControlFlow::Break(());
                            }
                        };
                        unsafe { server::raw::stop(root) };
                        let flow = Id::new(native.handle, id.stream_id());
                        native.life.observe(Event::TaskPollReady(flow));
                        let cancel = native.h3.ingress().cancelled(
                            native.conn,
                            id.stream_id(),
                            native.life,
                            native.handle,
                        );
                        if !matches!(cancel, Ok(false)) {
                            drop(value);
                            drop(entry);
                            for rest in quota {
                                *rest += 1;
                            }
                            drop(task);
                            break 'reply selected.finish(
                                &mut native,
                                id,
                                false,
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
                            drop(value);
                            drop(entry);
                            for rest in quota {
                                *rest += 1;
                            }
                            drop(task);
                            break 'reply selected.finish(
                                &mut native,
                                id,
                                false,
                                Err(error.code()),
                                None,
                            );
                        }
                        let method = unsafe { ptr::addr_of!((*place).method).read() };
                        let owner = unsafe { server::raw::vacant(root.cast::<u8>()) };
                        let writer = Encoder::new::<O, id::Handle<id::Driver<'d>, ID>>(
                            native.h3.h3_mut(),
                            id.target(),
                            method,
                            owner,
                            Complete(Outcome::Completed),
                        );
                        let error = 'failed: {
                            let reply;
                            let source;
                            {
                                match writer.consume::<R, V, _>(
                                    request,
                                    value,
                                    (entry.borrow::<Tag>(), body_tag, true),
                                ) {
                                    Ok(output) => (reply, source) = output,
                                    Err(error) => break 'failed error,
                                }
                            }
                            let owner = reply;
                            'no_stream: {
                                {
                                    let source = source;
                                    match source {
                                        Some(source) => drop(source.into_uninit()),
                                        None => break 'no_stream,
                                    }
                                }
                                let entry = unsafe { entry.assume_init::<Tag>() };
                                break 'reply unsafe {
                                    selected.stream::<true, _, _, _, _, _, N>(
                                        root,
                                        id,
                                        owner,
                                        task,
                                        entry,
                                        quota,
                                        &mut native,
                                    )
                                };
                            }
                            drop(entry);
                            for rest in quota {
                                *rest += 1;
                            }
                            drop(task);
                            break 'reply unsafe {
                                selected.send_reply::<true, _, _, _>(
                                    root.cast(),
                                    id,
                                    owner,
                                    false,
                                    &mut native,
                                )
                            };
                        };
                        let code = failure::response(native.life, native.handle, id, error);
                        drop(entry);
                        for rest in quota {
                            *rest += 1;
                        }
                        drop(task);
                        selected.finish(&mut native, id, false, Err(code), None)
                    }
                }
                Err(error) => {
                    manifold::close_connection_scoped(&mut conn, error.code());
                    drop(value);
                    drop(entry);
                    for rest in quota {
                        *rest += 1;
                    }
                    ControlFlow::Break(())
                }
            };
            if flush.is_continue() {
                state.flush_h3(life, &mut conn, handle);
            }
            conn.set_ready(state.has_work());
            conn.set_deadline(state.deadline());
            Ok(())
        }) {
            Ok(()) => flow(queue, build),
            Err(flow) => flow,
        }
    }
}

impl<'d, A: server::raw::Application<'d, ID>, R, const ID: u8> Stream<'d, R, ID> for A {}
