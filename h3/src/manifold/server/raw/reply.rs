use crate::{
    conn::io::replies::Pending,
    frame::ErrorCode,
    manifold::{
        encoder::pending::Initial,
        server::{
            self, failure,
            lane::Plan,
            rotation,
            task::{flow, ingress, pending},
        },
    },
};
use dope::core::executor::task::storage::fixed::schedule::ready::owned;
use dope::core::{
    driver::{
        self,
        schedule::{app::step, ready},
    },
    executor::task::{Fiber, storage::fixed::schedule},
};
use dope_quic::{conn::id, runtime::mux::auth, stream::Retain, wire::stream};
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
use std::{convert::Infallible, ops::ControlFlow, pin::Pin, ptr, task::Poll};

pub(super) struct Ready<'a, 'd, Q, V, const ID: u8> {
    pub(super) slot: schedule::raw::Vacant<
        'a,
        'd,
        Q,
        server::Handle<'d, ID>,
        owned::Dequeued<'a, 'd, server::Handle<'d, ID>>,
    >,
    pub(super) queue: Pin<&'a owned::Queue<'d, server::Handle<'d, ID>>>,
    pub(super) target: server::Handle<'d, ID>,
    pub(super) request: Id<'d>,
    pub(super) value: V,
}

pub(super) fn future<'a, 'turn, 'd, Q, F, P, O, const ID: u8>(
    item: super::Selected<'a, 'turn, 'd, Q, P, ID>,
    driver: &mut driver::Local<'d>,
    life: &mut O,
    parent: Option<ready::Target<'d>>,
) -> Result<Ready<'a, 'd, Q, F::Output, ID>, step::Flow>
where
    F: Fiber<'d>,
    P: schedule::raw::Variant<Q, Value = schedule::raw::Future<P, F, Id<'d>>>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>,
{
    let (mut selected, mut context, permit) = item.into_parts(driver);
    let mut future = selected.parts_mut().0.value();
    let admitted = context.admitted(permit);
    // SAFETY: this dequeued owner destroys its pinned future before exposing the output.
    let Poll::Ready(value) = (unsafe { admitted.invoke(future.as_mut().fiber()).0 }) else {
        return Err(pending::<true, _, _, _, ID>(
            selected,
            context.into_requeue(),
            life,
            parent,
        ));
    };
    let request = future.as_ref().get_ref().id;
    let mut record = selected.into_parts().0;
    let queue = record.owners();
    let target = *record.target();
    let slot = unsafe { record.clear() };
    let _ = context.into_requeue();
    Ok(Ready {
        slot,
        queue,
        target,
        request,
        value,
    })
}

pub trait Reply<'d, R, X: Plan<'d, ID, App = Self>, const ID: u8>:
    server::raw::Application<'d, ID>
{
    fn poll<'plane, 'turn, 'scope, V, F, Case, L, Auth, const N: usize>(
        selected: super::Selected<'plane, 'turn, 'd, Self::Queued, Case, ID>,
        driver: &mut driver::Local<'d>,
        quota: task::Quota<'_, N>,
        conns: super::Connections<'scope, 'd, Auth, X, ID, L>,
        life: &mut X::Mode,
        parent: Option<ready::Target<'d>>,
    ) -> step::Flow
    where
        F: Fiber<'d, Output = V>,
        R: PolicyOf,
        V: dispatch::Emit<'d, 'd, R, Infallible>,
        Case: Copy
            + schedule::raw::Variant<Self::Queued, Value = schedule::raw::Future<Case, F, Id<'d>>>,
        X::Recv: Retain<'d>,
        L: rotation::Policy<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        let Ready {
            slot,
            target,
            queue,
            request,
            value,
        } = match future(selected, driver, life, parent) {
            Ok(ready) => ready,
            Err(flow) => return flow,
        };
        quota.release(slot);
        if let Some(parent) = parent {
            parent.wake();
        }
        let now = driver.driver_ref().clock().now();
        let handle = target.connection();
        let id = target.request();
        conns.run(handle, |access| {
            let Ok((state, mut conn)) = access else {
                drop(value);
                return;
            };
            let flush = match state.task::<X>(target, life, &mut conn, now) {
                Some((selected, mut native)) => 'reply: {
                    use life::exchange::Id;
                    let place = selected.slot;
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
                                let cancel = ingress::cancelled(&mut native, id);
                                if !matches!(cancel, Ok(false)) {
                                    break 'reply slot.finish(
                                        &mut native,
                                        id,
                                        closing,
                                        Ok(Outcome::Cancelled),
                                        cancel.err(),
                                    );
                                }
                                if native
                                    .deadline
                                    .stage(id.entry(), Transition::ResponseReady, native.now)
                                    .is_err()
                                {
                                    break 'prepare Err(ErrorCode::Internal);
                                }
                                let method = unsafe { ptr::addr_of!((*place).method).read() };
                                let owner = unsafe { server::raw::vacant(entry.cast::<u8>()) };
                                let writer =
                                    native.encoder(id, method, owner, Complete(Outcome::Completed));
                                let reply = match writer.consume::<R, V, ()>(request, value, ()) {
                                    Ok((reply, _)) => reply,
                                    Err(ref error) => {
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
                                    slot::raw::Init::assume_init(server::raw::vacant::<
                                        Pending<'d, Initial<X::Retention>>,
                                    >(
                                        entry.cast::<u8>()
                                    ))
                                };
                                drop(value);
                                Pending::discard(
                                    owner,
                                    native.h3.h3_mut().reply(),
                                    (id.target(), None),
                                );
                                Err(ErrorCode::Internal)
                            }
                            server::raw::Entry::Responding(code) => {
                                let code = *code;
                                closing = true;
                                unsafe { server::raw::stop(entry) };
                                drop(value);
                                let cancel = ingress::cancelled(&mut native, id);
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
                            slot.send_reply::<true, X>(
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
                None => {
                    drop(value);
                    ControlFlow::Break(())
                }
            };
            state.settle_task(flush, life, &mut conn, handle);
        });
        flow(queue, parent.is_some())
    }
}

impl<'d, R, X: Plan<'d, ID>, const ID: u8> Reply<'d, R, X, ID> for X::App {}
