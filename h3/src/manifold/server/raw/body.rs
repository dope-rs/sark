use crate::{
    conn::io::{replies, write::plan::Plan},
    frame::ErrorCode,
    manifold::{
        self,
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
    executor::task::{Stream, storage::fixed::schedule},
};
use dope_quic::{
    conn::id,
    runtime::mux::{auth, router},
    stream::{Retain, release},
    wire::stream,
};
use o3::buffer::hold::evidence::{Off, On};
use sark_core::{
    life::{self, Outcome},
    manifold::{stream::Boundary, task},
};
use sark_http::{
    owner::{Change, Effect, cause::Acquire},
    payload::response::dispatch::chunk::Chunk,
};
use std::{fmt::Debug, ops::ControlFlow, pin::Pin, ptr, task::Poll};

pub trait Body<'d, const ID: u8>: server::raw::Application<'d, ID> {
    fn poll<'plane, 'turn, 'scope, S, Case, O, L, E, B, Auth, const N: usize>(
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
        S: Stream<'d>,
        S::Item: TryInto<Chunk<'d>>,
        <S::Item as TryInto<Chunk<'d>>>::Error: Debug,
        Case: Copy + schedule::raw::Variant<Self::Queued, Value = task::Body<Case, S>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: state::State<'d>,
        B: Retain<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        use crate::manifold::server::failure::Event::Response;

        const {
            assert!(N <= 1);
        }
        let (mut selected, mut context, permit) = selected.into_parts(driver);
        let output = {
            let mut value = selected.parts_mut().0.value();
            let fields = unsafe { value.as_mut().get_unchecked_mut() };
            let admit = context.admitted(permit);
            if fields.held {
                drop(admit);
                let requeue = context.take_requeue();
                drop(context);
                return pending::<false, _, _, _, ID>(selected, requeue, life, build, parent);
            }
            match unsafe { admit.advance(Pin::new_unchecked(&mut fields.stream)) } {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Some(item)) => {
                    fields.held = true;
                    Poll::Ready(Some(item.try_into()))
                }
                Poll::Ready(None) => Poll::Ready(None),
            }
        };
        let requeue = context.take_requeue();
        drop(context);
        let item = match output {
            Poll::Pending => {
                return pending::<true, _, _, _, ID>(selected, requeue, life, build, parent);
            }
            Poll::Ready(item) => item,
        };
        let queue = selected.parts_mut().0.owners();
        if let Some(item) = item {
            let mut entry = selected.into_parts().0.idle();
            let target = *entry.target();
            if build {
                parent.wake();
            }
            let item = match item {
                Ok(item) => item,
                Err(error) => {
                    life.failure(Response {
                        conn: target.connection(),
                        stream: target.stream(),
                        error: &error,
                    });
                    drop(error);
                    return match conns.run(target.connection(), |access| {
                        let (state, mut conn) = match access {
                            Ok(access) => access,
                            Err(_) => {
                                let flow = flow(queue, build);
                                entry.discard();
                                for rest in quota {
                                    *rest += 1;
                                }
                                return Err(flow);
                            }
                        };
                        let handle = target.connection();
                        let flush = match state.requests.entries.entry(target.request()) {
                            Ok(root) => {
                                entry.discard();
                                for rest in quota {
                                    *rest += 1;
                                }
                                root.end_body(
                                    &mut head::Head {
                                        h3: &mut state.h3,
                                        deadline: &mut state.deadline,
                                        life,
                                        conn: &mut conn,
                                        handle,
                                        now,
                                    },
                                    Err(ErrorCode::Internal),
                                )
                            }
                            Err(error) => {
                                manifold::close_connection_scoped(&mut conn, error.code());
                                entry.discard();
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
                    };
                }
            };
            if let Err(flow) = conns.run(target.connection(), |access| {
                let (state, mut conn) = match access {
                    Ok(access) => access,
                    Err(_) => {
                        let flow = flow(queue, build);
                        drop(item);
                        entry.discard();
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
                            let item = item;
                            use life::exchange::Id;
                            use sark_core::life::owners::Projection;
                            let id = selected.id();
                            let place = ptr::from_mut(&mut selected.entry.get_mut().entry);
                            let task = match unsafe { &mut *place } {
                                server::raw::Entry::Streaming(task) => unsafe {
                                    ptr::from_mut(task).read()
                                },
                                _ => {
                                    entry.discard();
                                    for rest in quota {
                                        *rest += 1;
                                    }
                                    break 'reply ControlFlow::Break(());
                                }
                            };
                            unsafe { server::raw::stop(place) };
                            let flow = Id::new(native.handle, id.stream_id());
                            let cancel = native.h3.ingress().cancelled(
                                native.conn,
                                id.stream_id(),
                                native.life,
                                native.handle,
                            );
                            let outcome = 'send: {
                                if !matches!(cancel, Ok(false)) {
                                    break 'send Ok(Outcome::Cancelled);
                                }
                                let plan = match replies::try_data(item) {
                                    Ok(plan) => plan,
                                    Err((error, item)) => {
                                        let code = failure::response(
                                            native.life,
                                            native.handle,
                                            id,
                                            error,
                                        );
                                        drop(item);
                                        break 'send Err(code);
                                    }
                                };
                                let owner =
                                    unsafe { server::raw::vacant(place.cast::<u8>()) }.insert(plan);
                                let sent = if O::STREAM_CHARGE {
                                    native
                                        .h3
                                        .h3_mut()
                                        .reply()
                                        .send_with::<On, _>(id.target(), (owner, Boundary::More))
                                        .map(Some)
                                } else {
                                    native
                                        .h3
                                        .h3_mut()
                                        .reply()
                                        .send_with::<Off, _>(id.target(), (owner, Boundary::More))
                                        .map(|_| None)
                                };
                                let charge = match sent {
                                    Ok(charge) => charge,
                                    Err((error, (owner, _)))
                                        if native.h3.h3().queues.is_pressure(&error) =>
                                    {
                                        drop(owner.into_uninit());
                                        unsafe {
                                            ptr::addr_of_mut!(
                                                (*place.cast::<server::raw::Payload<
                                                    Plan<Chunk<'d>>,
                                                    Self::Task,
                                                >>(
                                                ))
                                                .other
                                            )
                                            .write(task);
                                            place
                                                .cast::<server::raw::Entry>()
                                                .write(server::raw::Entry::Chunk((), ()));
                                        }
                                        drop(entry);
                                        selected.queue::<true, false>();
                                        break 'reply native.flow();
                                    }
                                    Err((error, (owner, _))) => {
                                        let code = failure::response(
                                            native.life,
                                            native.handle,
                                            id,
                                            error,
                                        );
                                        drop(owner);
                                        break 'send Err(code);
                                    }
                                };
                                if let Some([charge]) = charge {
                                    Projection::new(native.life).apply(Effect::new(
                                        flow,
                                        charge,
                                        Change::StagingAcquired(Acquire::StreamChunk),
                                    ));
                                }
                                unsafe { place.write(server::raw::Entry::Streaming(task)) };
                                entry.value().clear_held();
                                entry.wake();
                                selected.idle();
                                break 'reply native.flow();
                            };
                            entry.discard();
                            for rest in quota {
                                *rest += 1;
                            }
                            drop(task);
                            selected.finish(&mut native, id, false, outcome, cancel.err())
                        }
                    }
                    Err(error) => {
                        manifold::close_connection_scoped(&mut conn, error.code());
                        drop(item);
                        entry.discard();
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
                return flow;
            }
        } else {
            let target = selected.into_parts().0.discard();
            for rest in quota {
                *rest += 1;
            }
            if build {
                parent.wake();
            }
            conns.run(target.connection(), |access| {
                let Ok((state, mut conn)) = access else {
                    return;
                };
                let handle = target.connection();
                let flush = match state.requests.entries.entry(target.request()) {
                    Ok(root) => root.end_body(
                        &mut head::Head {
                            h3: &mut state.h3,
                            deadline: &mut state.deadline,
                            life,
                            conn: &mut conn,
                            handle,
                            now,
                        },
                        Ok(()),
                    ),
                    Err(error) => {
                        manifold::close_connection_scoped(&mut conn, error.code());
                        ControlFlow::Break(())
                    }
                };
                if flush.is_continue() {
                    state.flush_h3(life, &mut conn, handle);
                }
                conn.set_ready(state.has_work());
                conn.set_deadline(state.deadline());
            });
        }
        flow(queue, build)
    }
}

impl<'d, A: server::raw::Application<'d, ID>, const ID: u8> Body<'d, ID> for A {}
