use crate::{
    frame::ErrorCode,
    manifold::server::{
        Selected, failure,
        lane::Plan,
        rotation,
        task::{flow, ingress, pending},
    },
};
use dope::core::driver::{
    self,
    schedule::{app::step, ready},
};
use dope_fiber::task::{context::Requeue, storage::fixed::schedule::entry};
use dope_quic::{conn::id, runtime::mux::auth, stream::Retain};
use o3::mem::slot;
use sark_core::{
    deadline::timeline::Transition,
    life::{self, Event, Mode as _, Outcome},
    manifold::task::{self, response::State::Complete},
};
use sark_http::{
    payload::response::dispatch::{self, route::PolicyOf},
    request::Id,
};
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow, task::Poll};

pub trait Stream<'d, R, X: Plan<'d, ID, App = Self>, const ID: u8>:
    super::Application<'d, ID>
{
    fn poll<'plane, 'scope, V, Tag, L, Auth, const N: usize>(
        selected: Selected<'plane, 'd, Self::Queued, ID>,
        outcome: Poll<(V, Id<'d>)>,
        requeue: Requeue,
        (driver, life): (&mut driver::Local<'d>, &mut X::Mode),
        (body_tag, quota): (Tag, task::Quota<'_, N>),
        conns: super::Connections<'scope, 'd, Auth, X, ID, L>,
        parent: Option<ready::Target<'d>>,
    ) -> step::Flow
    where
        R: PolicyOf,
        V: dispatch::Emit<'d, 'd, R, Infallible>,
        Tag: entry::Variant<Self::Queued, Value = task::Body<Tag, V::Stream>>,
        X::Recv: Retain<'d>,
        L: rotation::Policy<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        let Poll::Ready((value, request)) = outcome else {
            return pending::<true, _, _, ID>(selected, requeue, life, parent);
        };
        let mut record = selected.into_parts().0;
        let queue = record.owners();
        let target = *record.target();
        let entry = record.idle().vacate();
        if let Some(parent) = parent {
            parent.wake();
        }
        let now = driver.driver_ref().clock().now();
        super::deliver::<X, L, Auth, ID>(conns, target, life, now, |bound| {
            use life::exchange::Id;
            let Some((mut selected, id, mut native)) = bound else {
                drop(value);
                quota.release(entry);
                return ControlFlow::Break(());
            };
            let task = match selected.entry.take() {
                super::Entry::Active(task) => task,
                other => {
                    selected.entry = other;
                    drop(value);
                    quota.release(entry);
                    return ControlFlow::Break(());
                }
            };
            let flow = Id::new(native.handle, id.stream_id());
            native.life.observe(Event::TaskPollReady(flow));
            let cancel = ingress::cancelled(&mut native, id);
            if !matches!(cancel, Ok(false)) {
                drop(value);
                quota.release(entry);
                drop(task);
                return selected.finish(
                    &mut native,
                    id,
                    false,
                    Ok(Outcome::Cancelled),
                    cancel.err(),
                );
            }
            if native
                .deadline
                .stage(id.entry(), Transition::ResponseReady, native.now)
                .is_err()
            {
                drop(value);
                quota.release(entry);
                drop(task);
                return selected.finish(&mut native, id, false, Err(ErrorCode::Internal), None);
            }
            let mut pending = MaybeUninit::uninit();
            let writer = native.encoder(
                id,
                selected.method,
                slot::Vacant::new(&mut pending),
                Complete(Outcome::Completed),
            );
            match writer.consume::<R, V, _>(request, value, (entry, body_tag, true)) {
                Ok((reply, Some(entry))) => {
                    selected.stream(id, reply, (task, entry, quota), &mut native)
                }
                Ok((reply, None)) => {
                    quota.refund();
                    drop(task);
                    selected.send_reply(id, reply, false, &mut native)
                }
                Err(error) => {
                    let code = failure::response(native.life, native.handle, id, &error);
                    quota.refund();
                    drop(task);
                    selected.finish(&mut native, id, false, Err(code), None)
                }
            }
        });
        flow(queue, parent.is_some())
    }
}

impl<'d, R, X: Plan<'d, ID>, const ID: u8> Stream<'d, R, X, ID> for X::App {}
