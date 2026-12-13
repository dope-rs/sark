use crate::manifold::server::task::ingress::head::Retirement;
use crate::{
    frame::ErrorCode,
    manifold::{
        requests,
        server::{
            self,
            lane::Plan,
            run::Entry,
            task::ingress::{self, head},
        },
    },
};
use dope::core::driver::{
    route::KeyTag,
    schedule::{clock::timer::Timer, ready::node::owner::Owner},
};
use dope_fiber::task::{
    context::wake::RootWaker,
    storage::{
        Scope, fixed,
        fixed::schedule::{self, entry},
    },
};
use o3::{
    base::num::Epoch,
    depot::arena::slab::external,
    mem::{Return, slot},
};
use sark_core::{
    body::{admit, credit, flow},
    deadline::timeline::Transition,
    life::{self, Event, Mode as _, Outcome, exchange},
    manifold::{
        Invoke, Route,
        task::{self, Body},
    },
    route::{Reject, Schema, fault},
};
use sark_http::request::Id;
use sark_task::{Denial, Quota, StreamSlot};
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow, pin::Pin};

type Pool<'d, Flat, const ID: u8> =
    schedule::Pool<'d, Flat, KeyTag<ID>, server::Handle<'d, ID>, server::Handle<'d, ID>>;

pub struct Tasks<'slot, 'brand, 'd, Flat, Case, const ID: u8, const N: usize> {
    pub scope: Scope<'brand, Pin<&'slot mut Pool<'d, Flat, ID>>>,
    pub quota: [&'slot mut u32; N],
    pub parent: RootWaker<'d>,
    pub tag: Case,
}

struct Streams<'slot, 'brand, 'd, Flat, Case, const ID: u8, const N: usize> {
    tasks: Tasks<'slot, 'brand, 'd, Flat, Case, ID, N>,
    target: server::Handle<'d, ID>,
}

impl<'slot, 'brand, 'd, Flat, Case, S, const ID: u8, const N: usize> StreamSlot<S>
    for Streams<'slot, 'brand, 'd, Flat, Case, ID, N>
where
    Case: entry::Variant<Flat, Value = Body<Case, S>>,
{
    type Owner = Result<
        Option<
            super::Installed<
                'slot,
                'slot,
                'd,
                fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>,
                Flat,
                ID,
                N,
            >,
        >,
        Reject,
    >;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let Some(source) = source else {
            return Ok(None);
        };
        let quota = Quota::available(self.tasks.quota).ok_or(Reject::Unavailable)?;
        let admit = self
            .tasks
            .scope
            .into_admit(Owner::from(self.target.connection()), self.tasks.parent)
            .map_err(Denial::reject)?;
        let (id, state) = admit.install::<Case>(
            Body {
                tag: self.tasks.tag,
                held: true,
                stream: source,
            },
            self.target,
        );
        Ok(Some((id, state.idle(), quota.charge())))
    }
}

impl<'slot, 'brand, 'd, Flat, Case, const ID: u8, const N: usize>
    Tasks<'slot, 'brand, 'd, Flat, Case, ID, N>
{
    pub fn open<'a, 'scope, R, S, Q, X: Plan<'d, ID>, O: credit::Origin>(
        self,
        mut bound: super::Input<'a, 'd, X, O, ID>,
        input: credit::Loan<super::Buffered<'d, Q, admit::Buffered>, O>,
        app: &S,
        ledger: &mut credit::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        X::App: super::Application<
                'd,
                ID,
                Queued = Flat,
                Task = fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>,
            >,
        Case: entry::Variant<Flat, Value = task::Body<Case, R::Stream<'d>>>,
        Q: Schema,
        Q::Body: flow::Buffer<'d>,
    {
        use life::exchange::Id;
        use server::Handle;
        let id = bound.id();
        let storage = Streams {
            tasks: self,
            target: Handle::from_request(native.handle, id),
        };
        let ((), head, body) = input.into_parts();
        let body = {
            let mut evidence = native.evidence(id);
            body.admit(ledger, &mut evidence)
        };
        let mut output = MaybeUninit::uninit();
        bound
            .live
            .row
            .transition(Transition::ResponseReady, native.now);
        let response = native.dispatch::<R, S, Q, _, { u8::MAX }>(
            id,
            bound.method(),
            (head, body),
            app,
            storage,
            slot::Vacant::new(&mut output),
        );
        let (code, outcome) = match response {
            Ok((reply, stored)) => match stored {
                Ok(Some(stored)) => {
                    let flow = Id::new(native.handle, id.stream_id());
                    native.life.observe(Event::TaskAdmitted(flow));
                    native.life.observe(Event::TaskPollReady(flow));
                    let cancel = ingress::cancelled(native, id);
                    if !matches!(cancel, Ok(false)) {
                        let (task, entry, quota) = stored;
                        let _ = quota.discard(entry);
                        drop(task);
                        head::discard(native, id, reply);
                        let _ = bound.live.finish(
                            native,
                            id,
                            false,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                        return ControlFlow::Break(());
                    }
                    let _ = bound.live.stream(id, reply, stored, native);
                    return ControlFlow::Break(());
                }
                Ok(None) => {
                    let _ = bound.live.publish(id, reply, false, native);
                    return ControlFlow::Break(());
                }
                Err(error) => {
                    head::discard(native, id, reply);
                    let codes = fault::Codes {
                        refused: ErrorCode::ExcessiveLoad,
                        ..ErrorCode::CODES
                    };
                    (codes.reject(error), Outcome::Cancelled)
                }
            },
            Err(ref failure) => head::abort(native, id, failure),
        };
        bound.live.remove();
        Retirement::Removed { discard: false }.reset(native, id, code, outcome);
        ControlFlow::Break(())
    }

    pub(super) fn start<'env, X, O, D, S, V, K>(
        self,
        bound: super::Input<'_, 'd, X, O, ID>,
        id: requests::Id,
        request: D,
        sequence: Id<'d>,
        handler: task::Handler<'_, 'env, 'd, K, S>,
        native: &mut head::Head<'_, '_, 'd, X, ID>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        'd: 'env,
        X: Plan<'d, ID>,
        O: credit::Origin,
        Case: entry::Variant<Flat, Value = entry::Future<Case, V, Id<'d>>>,
        K: Copy + FnOnce((D, &'env S, Timer<'d>)) -> V,
        X::App: super::Application<
                'd,
                ID,
                Task = fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>,
            >,
    {
        let denial = 'admit: {
            let Some(quota) = Quota::available(self.quota) else {
                break 'admit Reject::Unavailable;
            };
            let target = server::Handle::from_request(native.handle, id);
            let permit = match self
                .scope
                .into_admit(Owner::from(target.connection()), self.parent)
            {
                Ok(permit) => permit,
                Err(error) => break 'admit error.reject(),
            };
            let (token, queued) = permit.install::<Case>(
                entry::Future {
                    tag: self.tag,
                    future: (*handler.make)((request, *handler.state, *handler.timer)),
                    id: sequence,
                },
                target,
            );
            Return::return_item(queued, ());
            quota.charge();
            let mut selected = bound.live;
            selected.entry = Entry::Active(token);
            selected.idle();

            native.life.observe(Event::TaskAdmitted(exchange::Id::new(
                native.handle,
                id.stream_id(),
            )));
            selected
                .row
                .transition(Transition::HandlerStarted, native.now);
            return ControlFlow::Break(());
        };
        drop(request);
        bound.live.stop(false).reset(
            native,
            id,
            ErrorCode::CODES.reject(denial),
            Outcome::Rejected,
        );
        ControlFlow::Break(())
    }
}
