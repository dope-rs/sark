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
            run::Entry,
            task::{flow, ingress, pending},
        },
    },
};
use dope::core::driver::{
    self,
    schedule::{app::step, ready},
};
use dope_fiber::task::context::Requeue;
use dope_quic::{conn::id, runtime::mux::auth, stream::Retain, wire::stream};
use sark_core::{
    life::{
        self, Outcome, exchange,
        session::report::{Report, Scope},
    },
    manifold::stream::Boundary,
};
use sark_http::field::metadata::{block, section::rules};
use sark_task::{Chunked, Quota, Storage as _};
use std::{fmt::Debug, ops::ControlFlow};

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
    use sark_core::life::exchange::Id;

    let reply = conn.reply();
    let result = if O::STREAM_CHARGE {
        reply
            .send_with::<On, _>(id.target(), input)
            .map(|[charge]| life.staging(Id::new(handle, id.stream_id()), charge))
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

pub trait Body<'d, X: Plan<'d, ID, App = Self>, const ID: u8>: super::Application<'d, ID> {
    fn poll<'plane, 'scope, E: Debug, L, Auth, const N: usize>(
        selected: server::Selected<'plane, 'd, Self::Queued, ID>,
        outcome: Chunked<'d, E>,
        requeue: Requeue,
        (driver, life): (&mut driver::Local<'d>, &mut X::Mode),
        quota: Quota<'_, N>,
        conns: super::Connections<'scope, 'd, Auth, X, ID, L>,
        parent: Option<ready::Target<'d>>,
    ) -> step::Flow
    where
        X::Recv: Retain<'d>,
        L: rotation::Policy<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        let (queue, target, chunk) = match outcome {
            Chunked::Held => {
                return pending::<false, _, _, ID>(selected, requeue, life, parent);
            }
            Chunked::Pending => {
                return pending::<true, _, _, ID>(selected, requeue, life, parent);
            }
            Chunked::Item(item) => {
                let mut record = selected.into_parts().0;
                let target = *record.target();
                let queue = record.owners();
                if let Some(parent) = parent {
                    parent.wake();
                }
                let chunk = match item {
                    Ok((item, boundary)) => Ok((item, boundary, record, quota)),
                    Err(error) => {
                        let flow = exchange::Id::new(target.connection(), target.stream());
                        life.external(Scope::Exchange(flow), &error);
                        drop(error);
                        quota.discard(record);
                        Err(false)
                    }
                };
                (queue, target, chunk)
            }
            Chunked::Done => {
                let record = selected.into_parts().0;
                let queue = record.owners();
                let target = quota.discard(record);
                if let Some(parent) = parent {
                    parent.wake();
                }
                (queue, target, Err(true))
            }
        };
        let now = driver.driver_ref().clock().now();
        super::deliver::<X, L, Auth, ID>(conns, target, life, now, |bound| match (bound, chunk) {
            (
                Some((mut selected, id, mut native)),
                Ok((item, boundary, mut entry, quota)),
            ) => 'reply: {
                let task = match selected.entry.take() {
                    Entry::Streaming(task) => task,
                    other => {
                        selected.entry = other;
                        quota.discard(entry);
                        break 'reply ControlFlow::Break(());
                    }
                };
                let cancel = ingress::cancelled(&mut native, id);
                let outcome = 'send: {
                    if !matches!(cancel, Ok(false)) {
                        break 'send Ok(Outcome::Cancelled);
                    }
                    let plan = match replies::try_data(item) {
                        Ok(plan) => plan,
                        Err((ref error, item)) => {
                            let code = failure::response(native.life, native.handle, id, error);
                            drop(item);
                            break 'send Err(code);
                        }
                    };
                    match send_chunk(
                        native.h3.h3_mut(),
                        native.life,
                        native.handle,
                        id,
                        (plan, boundary),
                    ) {
                        Ok(ControlFlow::Break((plan, boundary))) => {
                            selected.entry = Entry::chunk(plan, task, boundary);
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
                    selected.entry = Entry::Streaming(task);
                    if Self::Queued::clear_held(entry.value()).is_break() {
                        quota.discard(entry);
                        selected.entry = Entry::Stopped;
                        break 'reply selected.finish(
                            &mut native,
                            id,
                            false,
                            Err(ErrorCode::Internal),
                            None,
                        );
                    }
                    entry.idle().wake();
                    selected.idle();
                    break 'reply native.flow();
                };
                quota.discard(entry);
                drop(task);
                selected.finish(&mut native, id, false, outcome, cancel.err())
            }
            (Some((root, id, mut native)), Err(send)) => {
                root.end_body::<false, _>(id, send, &mut native)
            }
            (None, Ok((item, _, entry, quota))) => {
                drop(item);
                quota.discard(entry);
                ControlFlow::Break(())
            }
            (None, Err(_)) => ControlFlow::Break(()),
        });
        flow(queue, parent.is_some())
    }
}

impl<'d, X: Plan<'d, ID>, const ID: u8> Body<'d, X, ID> for X::App {}
