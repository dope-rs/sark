use crate::manifold::server::task::ingress::head::Retirement;
use crate::{
    conn::io::replies::Pending,
    frame::ErrorCode,
    manifold::{
        owners::Projection,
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
    schedule::clock::timer::Timer,
    schedule::ready::node::{Error, owner::Owner},
};
use dope_fiber::task::{
    context::wake::RootWaker,
    storage::{
        Scope, fixed,
        fixed::schedule::{self, entry, queue, queue::Error::Task},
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
    life::{self, Event, Mode as _, Outcome},
    manifold::{
        Invoke, Route,
        task::{self, Body, response::StreamSlot},
    },
    route::{Reject, Schema},
};
use sark_http::request::Id;
use std::{convert::Infallible, mem::MaybeUninit, num::NonZero, ops::ControlFlow, pin::Pin};

type Pool<'d, Flat, const ID: u8> =
    schedule::Pool<'d, Flat, KeyTag<ID>, server::Handle<'d, ID>, server::Handle<'d, ID>>;

type Admission<'slot, 'brand, 'd, Flat, const ID: u8> = entry::Admission<
    'slot,
    'brand,
    'd,
    Flat,
    KeyTag<ID>,
    server::Handle<'d, ID>,
    server::Handle<'d, ID>,
>;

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
        queue::Error<server::Handle<'d, ID>>,
    >;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let Some(source) = source else {
            return Ok(None);
        };
        let Tasks {
            scope,
            quota,
            parent,
            tag,
        } = self.tasks;
        let (admit, quota) = Tasks::<_, Case, ID, N>::admit(scope, quota, parent, self.target)?;
        let (id, state) = admit.install::<Case>(
            Body {
                tag,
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
    fn admit(
        scope: Scope<'brand, Pin<&'slot mut Pool<'d, Flat, ID>>>,
        quota: [&'slot mut u32; N],
        parent: RootWaker<'d>,
        target: server::Handle<'d, ID>,
    ) -> Result<
        (
            Admission<'slot, 'brand, 'd, Flat, ID>,
            task::Available<'slot, N>,
        ),
        queue::Error<server::Handle<'d, ID>>,
    > {
        let Some(quota) = task::Quota::available(quota) else {
            return Err(Task(Error::Capacity {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }));
        };
        scope
            .into_admit(Owner::from(target.connection()), parent)
            .map(|admit| (admit, quota))
    }

    pub fn open<'a, 'scope, R, S, Q, X: Plan<'d, ID>, O: credit::Origin>(
        self,
        bound: super::Input<'a, 'd, X, O, ID>,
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
                        Pending::discard(&reply, native.h3.h3_mut().reply(), (id.target(), None));
                        drop(reply);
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
                    let code = match error {
                        Task(Error::Capacity { .. }) | queue::Error::IdentityExhausted => {
                            ErrorCode::ExcessiveLoad
                        }
                        Task(Error::ParentStale | Error::WakeHopCeiling { .. })
                        | queue::Error::Owner(_) => ErrorCode::Internal,
                    };
                    Pending::discard(&reply, native.h3.h3_mut().reply(), (id.target(), None));
                    drop(reply);
                    bound.live.remove();
                    (code, Outcome::Cancelled)
                }
            },
            Err(error) => {
                bound.live.remove();
                head::abort(native, id, error)
            }
        };
        Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
        native.retired(id, Retirement::Removed { discard: false }, outcome);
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
        use server::Handle;
        let target = Handle::from_request(native.handle, id);
        let token = {
            let Self {
                scope,
                quota,
                parent,
                tag,
            } = self;
            let (permit, quota) = match Self::admit(scope, quota, parent, target) {
                Ok(permit) => permit,
                Err(error) => {
                    drop(request);
                    let fate = bound.live.stop(false);
                    let code = ErrorCode::CODES.reject(Reject::from(error));
                    Projection::new(native.life, native.handle).reset(
                        native.conn,
                        id.target(),
                        code,
                    );
                    native.retired(id, fate, life::Outcome::Rejected);
                    return ControlFlow::Break(());
                }
            };
            let (token, queued) = permit.install::<Case>(
                entry::Future {
                    tag,
                    future: (*handler.make)((request, *handler.state, *handler.timer)),
                    id: sequence,
                },
                target,
            );
            Return::return_item(queued, ());
            quota.charge();
            token
        };
        let mut selected = bound.live;
        selected.entry = Entry::Active(token);
        selected.idle();
        {
            use sark_core::life::exchange::Id;

            native
                .life
                .observe(Event::TaskAdmitted(Id::new(native.handle, id.stream_id())));
            if native
                .deadline
                .stage(id.entry(), Transition::HandlerStarted, native.now)
                .is_err()
            {
                native.close(ErrorCode::Internal);
            }
        }
        ControlFlow::Break(())
    }
}
