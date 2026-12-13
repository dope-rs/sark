use crate::{
    conn::io::replies::Pending,
    frame::ErrorCode,
    manifold::server::{
        failure,
        lane::Plan,
        rotation,
        task::{ingress, pending},
    },
};
use dope::core::driver::{
    self,
    schedule::{
        app::step,
        ready::{self, node::owner::Scope::Any},
    },
};
use dope_quic::{conn::id, runtime::mux::auth, stream::Retain};
use o3::mem::slot;
use sark_core::{
    http::payload::response::dispatch::{self, route::PolicyOf},
    life::{self, Event, Mode as _, Outcome},
    manifold::{
        deadline::timeline::Transition,
        task::{
            Quota,
            entry::{Detached, Ready as _},
            response::State::Complete,
        },
    },
    request::Id,
};
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow, task::Poll};

pub trait Reply<'d, R, X: Plan<'d, ID, App = Self>, const ID: u8>:
    super::Application<'d, ID>
{
    fn poll<'scope, V, L, Auth, const N: usize>(
        record: impl Detached<Value = Self::Queued, Target = Self::Target>,
        outcome: Poll<(V, Id<'d>)>,
        requeue: bool,
        (driver, life): (&mut driver::Local<'d>, &mut X::Mode),
        quota: Quota<'_, N>,
        conns: super::Connections<'scope, 'd, Auth, X, ID, L>,
        parent: Option<ready::Target<'d>>,
    ) -> step::Flow
    where
        R: PolicyOf,
        V: dispatch::Emit<'d, 'd, R, Infallible>,
        X::Recv: Retain<'d>,
        L: rotation::Policy<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        let Poll::Ready((value, request)) = outcome else {
            return pending::<true, _, _, ID>(record, requeue, life, parent);
        };
        let queue = record.owners();
        let target = quota.discard(record);
        if let Some(parent) = parent {
            parent.wake();
        }
        let now = driver.driver_ref().clock().now();
        super::deliver::<X, L, Auth, ID>(conns, target, life, now, |bound| {
            use life::exchange::Id;
            let Some((mut slot, id, mut native)) = bound else {
                drop(value);
                return ControlFlow::Break(());
            };
            let mut output = MaybeUninit::uninit();
            let closing;
            let prepared = match &slot.entry {
                super::Entry::Active(_) => {
                    closing = false;
                    slot.entry = super::Entry::Stopped;
                    let flow = Id::new(native.handle, id.stream_id());
                    native.life.observe(Event::TaskPollReady(flow));
                    let cancel = ingress::cancelled(&mut native, id);
                    if !matches!(cancel, Ok(false)) {
                        return slot.finish(
                            &mut native,
                            id,
                            false,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                    }
                    slot.row.transition(Transition::ResponseReady, native.now);
                    let writer = native.encoder(
                        id,
                        slot.method,
                        slot::Vacant::new(&mut output),
                        Complete(Outcome::Completed),
                    );
                    match writer.consume::<R, V, ()>(request, value, ()) {
                        Ok((reply, _)) => Ok(reply),
                        Err(ref error) => {
                            Err(failure::response(native.life, native.handle, id, error))
                        }
                    }
                }
                pending @ (super::Entry::Response(initial) | super::Entry::Closing(initial)) => {
                    closing = matches!(pending, super::Entry::Closing(_));
                    drop(value);
                    Pending::discard(initial, native.h3.h3_mut().reply(), (id.target(), None));
                    slot.entry = super::Entry::Stopped;
                    Err(ErrorCode::Internal)
                }
                super::Entry::Responding(code) => {
                    closing = true;
                    let code = *code;
                    slot.entry = super::Entry::Stopped;
                    drop(value);
                    let cancel = ingress::cancelled(&mut native, id);
                    if !matches!(cancel, Ok(false)) {
                        return slot.finish(
                            &mut native,
                            id,
                            true,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                    }
                    native.status(slot::Vacant::new(&mut output), id, slot.method, code)
                }
                _ => return ControlFlow::Break(()),
            };
            match prepared {
                Ok(owner) => slot.send_reply(id, owner, closing, &mut native),
                Err(code) => slot.finish(&mut native, id, closing, Err(code), None),
            }
        });
        queue.flow(Any, parent.is_some())
    }
}

impl<'d, R, X: Plan<'d, ID>, const ID: u8> Reply<'d, R, X, ID> for X::App {}
