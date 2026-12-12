use crate::{
    conn::{
        Connection, Refusal,
        io::{replies, write::Stage},
    },
    frame::ErrorCode,
    manifold::{
        requests,
        server::{
            self, failure,
            lane::Plan,
            rotation,
            task::{flow, ingress, pending},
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
use dope_quic::{conn::id, runtime::mux::auth, stream::Retain, wire::stream};
use sark_core::{
    life::{
        self, Outcome, exchange,
        session::report::{Report, Scope},
    },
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
    O: life::Mode<C, stream::Id> + Report<C, stream::Id, crate::conn::Error>,
{
    use o3::buffer::hold::evidence::{Off, On};
    use sark_core::life::{exchange::Id, owners::Projection};
    use sark_http::owner::{Change, Effect, cause::Acquire};

    let reply = conn.reply();
    let result = if O::STREAM_CHARGE {
        reply
            .send_with::<On, _>(id.target(), input)
            .map(|[charge]| {
                Projection::new(life).apply(Effect::new(
                    Id::new(handle, id.stream_id()),
                    charge,
                    Change::StagingAcquired(Acquire::StreamChunk),
                ));
            })
    } else {
        reply.send_with::<Off, _>(id.target(), input).map(|[]| ())
    };
    match result {
        Ok(()) => Ok(ControlFlow::Continue(())),
        Err((Refusal::Pressure(_), input)) => Ok(ControlFlow::Break(input)),
        Err((Refusal::Fatal(ref error), input)) => {
            let code = failure::response(life, handle, id, error);
            drop(input);
            Err(code)
        }
    }
}

pub trait Body<'d, X: Plan<'d, ID, App = Self>, const ID: u8>:
    server::raw::Application<'d, ID>
{
    fn poll<'plane, 'turn, 'scope, S, Case, L, Auth, const N: usize>(
        selected: super::Selected<'plane, 'turn, 'd, Self::Queued, Case, ID>,
        driver: &mut driver::Local<'d>,
        quota: task::Quota<'_, N>,
        conns: super::Connections<'scope, 'd, Auth, X, ID, L>,
        life: &mut X::Mode,
        parent: Option<ready::Target<'d>>,
    ) -> step::Flow
    where
        S: Stream<'d>,
        S::Item: TryInto<Chunk<'d>>,
        <S::Item as TryInto<Chunk<'d>>>::Error: Debug,
        Case: Copy + schedule::raw::Variant<Self::Queued, Value = task::Body<Case, S>>,
        X::Recv: Retain<'d>,
        L: rotation::Policy<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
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
        let mut record = selected.into_parts().0;
        let target = *record.target();
        let queue = record.owners();
        let chunk = match item {
            Some(item) => {
                if let Some(parent) = parent {
                    parent.wake();
                }
                match item {
                    Ok((item, boundary)) => Ok((item, boundary, record, quota)),
                    Err(error) => {
                        let flow = exchange::Id::new(target.connection(), target.stream());
                        life.external(Scope::Exchange(flow), &error);
                        drop(error);
                        quota.discard(record);
                        Err(false)
                    }
                }
            }
            None => {
                quota.discard(record);
                if let Some(parent) = parent {
                    parent.wake();
                }
                Err(true)
            }
        };
        let now = driver.driver_ref().clock().now();
        let handle = target.connection();
        let id = target.request();
        conns.run(handle, |access| {
            let Ok((state, mut conn)) = access else {
                if let Ok((item, _, entry, quota)) = chunk {
                    drop(item);
                    quota.discard(entry);
                }
                return;
            };
            let flush = match (state.task::<X>(target, life, &mut conn, now), chunk) {
                (Some((mut selected, mut native)), Ok((item, boundary, mut entry, quota))) => {
                    'reply: {
                        let place = ptr::from_mut(&mut selected.entry);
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
                                Err((ref error, item)) => {
                                    let code =
                                        failure::response(native.life, native.handle, id, error);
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
                                    drop(entry.idle());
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
                            entry.idle().wake();
                            selected.idle();
                            break 'reply native.flow();
                        };
                        quota.discard(entry);
                        drop(task);
                        selected.finish(&mut native, id, false, outcome, cancel.err())
                    }
                }
                (Some((root, mut native)), Err(send)) => {
                    root.end_body::<false, X>(id, send, &mut native)
                }
                (None, Ok((item, _, entry, quota))) => {
                    drop(item);
                    quota.discard(entry);
                    ControlFlow::Break(())
                }
                (None, Err(_)) => ControlFlow::Break(()),
            };
            state.settle_task(flush, life, &mut conn, handle);
        });
        flow(queue, parent.is_some())
    }
}

impl<'d, X: Plan<'d, ID>, const ID: u8> Body<'d, X, ID> for X::App {}
