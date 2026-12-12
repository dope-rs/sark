use crate::{
    frame::ErrorCode,
    manifold::server::{
        self, failure,
        lane::Plan,
        rotation,
        task::{flow, ingress},
    },
};
use dope::core::{
    driver::{
        self,
        schedule::{app::step, ready},
    },
    executor::task::{Fiber, storage::fixed::schedule},
};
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
use std::{convert::Infallible, ops::ControlFlow, ptr};

pub trait Stream<'d, R, X: Plan<'d, ID, App = Self>, const ID: u8>:
    server::raw::Application<'d, ID>
{
    fn poll<'plane, 'turn, 'scope, V, F, Case, Tag, L, Auth, const N: usize>(
        selected: super::Selected<'plane, 'turn, 'd, Self::Queued, Case, ID>,
        driver: &mut driver::Local<'d>,
        body_tag: Tag,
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
        Tag: Copy + schedule::raw::Variant<Self::Queued, Value = task::Body<Tag, V::Stream>>,
        X::Recv: Retain<'d>,
        L: rotation::Policy<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        use crate::manifold::server::raw::reply;

        let reply::Ready {
            slot,
            target,
            queue,
            request,
            value,
        } = match reply::future(selected, driver, life, parent) {
            Ok(ready) => ready,
            Err(flow) => return flow,
        };
        let mut entry = slot.idle();
        if let Some(parent) = parent {
            parent.wake();
        }
        let now = driver.driver_ref().clock().now();
        let handle = target.connection();
        let id = target.request();
        conns.run(handle, |access| {
            let Ok((state, mut conn)) = access else {
                drop(value);
                quota.release(entry);
                return;
            };
            let flush = match state.task::<X>(target, life, &mut conn, now) {
                Some((selected, mut native)) => 'reply: {
                    use life::exchange::Id;
                    let place = selected.slot;
                    let root = unsafe { ptr::addr_of_mut!((*place).entry) };
                    let task = match unsafe { &mut *root } {
                        server::raw::Entry::Active(task) => unsafe { ptr::from_mut(task).read() },
                        _ => {
                            drop(value);
                            quota.release(entry);
                            break 'reply ControlFlow::Break(());
                        }
                    };
                    unsafe { server::raw::stop(root) };
                    let flow = Id::new(native.handle, id.stream_id());
                    native.life.observe(Event::TaskPollReady(flow));
                    let cancel = ingress::cancelled(&mut native, id);
                    if !matches!(cancel, Ok(false)) {
                        drop(value);
                        quota.release(entry);
                        drop(task);
                        break 'reply selected.finish(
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
                        break 'reply selected.finish(
                            &mut native,
                            id,
                            false,
                            Err(ErrorCode::Internal),
                            None,
                        );
                    }
                    let method = unsafe { ptr::addr_of!((*place).method).read() };
                    let owner = unsafe { server::raw::vacant(root.cast::<u8>()) };
                    let writer = native.encoder(id, method, owner, Complete(Outcome::Completed));
                    let staged = writer
                        .consume::<R, V, _>(request, value, (entry.borrow::<Tag>(), body_tag, true))
                        .map(|(reply, source)| {
                            (reply, source.map(slot::Occupied::into_uninit).is_some())
                        });
                    match staged {
                        Ok((reply, true)) => {
                            // SAFETY: the encoder installed Tag at this vacancy and released its loan.
                            let entry = unsafe { entry.assume_init::<Tag>() };
                            unsafe {
                                selected.stream::<true, _, _, X, N>(
                                    place,
                                    id,
                                    reply,
                                    (task, entry, quota),
                                    &mut native,
                                )
                            }
                        }
                        Ok((reply, false)) => {
                            quota.release(entry);
                            drop(task);
                            unsafe {
                                selected.send_reply::<true, X>(
                                    root.cast(),
                                    id,
                                    reply,
                                    false,
                                    &mut native,
                                )
                            }
                        }
                        Err(error) => {
                            let code = failure::response(native.life, native.handle, id, &error);
                            quota.release(entry);
                            drop(task);
                            selected.finish(&mut native, id, false, Err(code), None)
                        }
                    }
                }
                None => {
                    drop(value);
                    quota.release(entry);
                    ControlFlow::Break(())
                }
            };
            state.settle_task(flush, life, &mut conn, handle);
        });
        flow(queue, parent.is_some())
    }
}

impl<'d, R, X: Plan<'d, ID>, const ID: u8> Stream<'d, R, X, ID> for X::App {}
