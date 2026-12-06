use crate::{
    conn::{
        Connection,
        io::{replies, write::Stage},
    },
    frame::ErrorCode,
    manifold::{
        self, requests,
        server::{
            self, deadline, failure, rotation,
            task::{
                flow,
                ingress::{self, head},
                pending,
            },
        },
    },
};
use dope::core::{
    driver::{
        self,
        schedule::{app::step, ready},
    },
    executor::task::{Stream, storage::fixed::schedule},
};
use dope_quic::{
    conn::id,
    runtime::mux::{auth, router},
    stream::{Retain, release},
    wire::stream,
};
use sark_core::{
    life::{self, Outcome},
    manifold::{stream::Boundary, task},
};
use sark_http::{
    field::metadata::{block, section::rules},
    payload::response::dispatch::chunk::Chunk,
};
use std::{fmt::Debug, ops::ControlFlow, pin::Pin, ptr, task::Poll};

pub(super) fn send_chunk<'d, C: Copy, O, P: rules::Policy, T: Stage<'d>>(
    conn: &mut Connection<'d, P, rules::RejectPush, block::Plan>,
    life: &mut O,
    handle: C,
    id: requests::Id,
    input: T,
) -> Result<ControlFlow<T>, ErrorCode>
where
    O: life::Mode<C, stream::Id> + failure::Sink<C>,
{
    use o3::buffer::hold::evidence::{Off, On};
    use sark_core::life::{exchange::Id, owners::Projection};
    use sark_http::owner::{Change, Effect, cause::Acquire};

    let reply = conn.reply();
    let result = if O::STREAM_CHARGE {
        reply.send_with::<On, _>(id.target(), input).map(Some)
    } else {
        reply.send_with::<Off, _>(id.target(), input).map(|[]| None)
    };
    match result {
        Ok(charge) => {
            if let Some([charge]) = charge {
                Projection::new(life).apply(Effect::new(
                    Id::new(handle, id.stream_id()),
                    charge,
                    Change::StagingAcquired(Acquire::StreamChunk),
                ));
            }
            Ok(ControlFlow::Continue(()))
        }
        Err((error, input)) if conn.queues.is_pressure(&error) => Ok(ControlFlow::Break(input)),
        Err((error, input)) => {
            let code = failure::response(life, handle, id, error);
            drop(input);
            Err(code)
        }
    }
}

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
        quota: task::Quota<'_, N>,
        conns: router::Set<
            'scope,
            'd,
            Auth,
            server::Session<'d, Self, ID, L, E, O::Retention>,
            ID,
            B,
        >,
        life: &mut O,
        parent: Option<ready::Target<'d>>,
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
        E: deadline::State<'d>,
        B: Retain<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        use crate::manifold::server::failure::Event::Response;

        let now = driver.driver_ref().clock().now();
        let (mut selected, mut context, permit) = selected.into_parts(driver);
        let output = {
            let mut value = selected.parts_mut().0.value();
            let fields = unsafe { value.as_mut().get_unchecked_mut() };
            if fields.held {
                let requeue = context.into_requeue();
                return pending::<false, _, _, _, ID>(selected, requeue, life, parent);
            }
            let admit = context.admitted(permit);
            match unsafe { admit.advance(Pin::new_unchecked(&mut fields.stream)) } {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Some(item)) => {
                    fields.held = true;
                    Poll::Ready(Some(item.try_into().map(|item| {
                        let boundary = if fields.stream.is_final() {
                            Boundary::End
                        } else {
                            Boundary::More
                        };
                        (item, boundary)
                    })))
                }
                Poll::Ready(None) => Poll::Ready(None),
            }
        };
        let requeue = context.into_requeue();
        let item = match output {
            Poll::Pending => {
                return pending::<true, _, _, _, ID>(selected, requeue, life, parent);
            }
            Poll::Ready(item) => item,
        };
        let queue = selected.parts_mut().0.owners();
        if let Some(item) = item {
            let mut entry = selected.into_parts().0.idle();
            let target = *entry.target();
            if let Some(parent) = parent {
                parent.wake();
            }
            let (item, boundary) = match item {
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
                                let flow = flow(queue, parent.is_some());
                                quota.discard(entry);
                                return Err(flow);
                            }
                        };
                        let handle = target.connection();
                        let flush = match state.requests.entries.entry(target.request()) {
                            Ok(root) => {
                                quota.discard(entry);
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
                                quota.discard(entry);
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
                        Ok(()) => flow(queue, parent.is_some()),
                        Err(flow) => flow,
                    };
                }
            };
            if let Err(flow) = conns.run(target.connection(), |access| {
                let (state, mut conn) = match access {
                    Ok(access) => access,
                    Err(_) => {
                        let flow = flow(queue, parent.is_some());
                        drop(item);
                        quota.discard(entry);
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
                            let id = selected.id();
                            let place = ptr::from_mut(&mut selected.entry.get_mut().entry);
                            let task = match unsafe { &mut *place } {
                                server::raw::Entry::Streaming(task) => unsafe {
                                    ptr::from_mut(task).read()
                                },
                                _ => {
                                    quota.discard(entry);
                                    break 'reply ControlFlow::Break(());
                                }
                            };
                            unsafe { server::raw::stop(place) };
                            let cancel = ingress::cancelled(&mut native, id);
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
                                match send_chunk(
                                    native.h3.h3_mut(),
                                    native.life,
                                    handle,
                                    id,
                                    (owner, boundary),
                                ) {
                                    Ok(ControlFlow::Break((owner, boundary))) => {
                                        unsafe {
                                            server::raw::Entry::hold_task::<true, _, _>(
                                                place.cast(),
                                                owner,
                                                task,
                                                server::raw::Entry::chunk(boundary),
                                            )
                                        };
                                        drop(entry);
                                        selected.queue::<true, false>();
                                        break 'reply native.flow();
                                    }
                                    Err(code) => break 'send Err(code),
                                    Ok(ControlFlow::Continue(())) if boundary == Boundary::End => {
                                        break 'send Ok(Outcome::Completed);
                                    }
                                    Ok(ControlFlow::Continue(())) => {}
                                }
                                unsafe { place.write(server::raw::Entry::Streaming(task)) };
                                entry.value().clear_held();
                                entry.wake();
                                selected.idle();
                                break 'reply native.flow();
                            };
                            quota.discard(entry);
                            drop(task);
                            selected.finish(&mut native, id, false, outcome, cancel.err())
                        }
                    }
                    Err(error) => {
                        manifold::close_connection_scoped(&mut conn, error.code());
                        drop(item);
                        quota.discard(entry);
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
            let target = quota.discard(selected.into_parts().0);
            if let Some(parent) = parent {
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
        flow(queue, parent.is_some())
    }
}

impl<'d, A: server::raw::Application<'d, ID>, const ID: u8> Body<'d, ID> for A {}
