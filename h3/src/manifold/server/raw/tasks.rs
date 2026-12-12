use crate::{
    conn::io::replies::Pending,
    frame::ErrorCode,
    manifold::{
        owners::Projection,
        requests,
        server::{
            self,
            lane::Plan,
            task::ingress::{self, head},
        },
    },
};
use dope::core::{
    driver::{
        route::KeyTag,
        schedule::ready::task::{Error, owner::Owner},
    },
    executor::task::{
        context::wake::RootWaker,
        storage::{
            Scope,
            fixed::{
                self,
                schedule::{
                    self,
                    queue::{self, Error::Task},
                },
            },
        },
    },
};
use o3::{base::num::Epoch, depot::arena::slab::external, mem::slot};
use sark_core::{
    body::{admit, credit, flow},
    decode,
    life::{self, Event, Mode as _, Outcome},
    manifold::{
        Invoke, Route,
        task::{self, Body, response::StreamSlot},
    },
    route::{Reject, Schema},
};
use std::{convert::Infallible, mem::MaybeUninit, num::NonZero, ops::ControlFlow, pin::Pin, ptr};

type Pool<'d, Flat, const ID: u8> =
    schedule::Pool<'d, Flat, KeyTag<ID>, server::Handle<'d, ID>, server::Handle<'d, ID>>;

type Admission<'slot, 'brand, 'd, Flat, const ID: u8> = schedule::raw::Admission<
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
    Case: schedule::raw::Variant<Flat, Value = Body<Case, S>>,
{
    type Owner = Result<
        Option<
            super::Installed<
                'slot,
                'slot,
                'd,
                fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>,
                Flat,
                Case,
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
        let (admit, quota) = match Tasks::<_, Case, ID, N>::admit(scope, quota, parent, self.target)
        {
            Ok(admit) => admit,
            Err(error) => {
                drop(source);
                return Err(error);
            }
        };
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
    pub(super) fn admit(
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

    /// # Safety
    /// The product is this root's initialized Ready variant and uses the supplied task scope.
    pub unsafe fn open<'a, 'scope, R, S, Q, T: Copy, X: Plan<'d, ID>, O: credit::Origin>(
        self,
        bound: server::raw::Input<'a, 'd, X, O, ID>,
        input: credit::raw::Loan<slot::Occupied<'a, super::Buffered<'d, T, Q, admit::Buffered>>, O>,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, X, ID>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        X::App: server::raw::Application<
                'd,
                ID,
                Queued = Flat,
                Task = fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>,
            >,
        Case: schedule::raw::Variant<Flat, Value = task::Body<Case, R::Stream<'d>>>,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
    {
        use life::exchange::Id;
        use server::Handle;
        let id = bound.id();
        let storage = Streams {
            tasks: self,
            target: Handle::from_request(native.handle, id),
        };
        let (head, body) = decode::raw::Buffered::take(input);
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
        let error = match response {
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
                        Pending::discard(reply, native.h3.h3_mut().reply(), (id.target(), None));
                        let _ = bound.live.finish(
                            native,
                            id,
                            false,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                        return ControlFlow::Break(());
                    }
                    unsafe {
                        let _ = bound
                            .live
                            .stream::<false, _, _, X, N>(bound.slot, id, reply, stored, native);
                    }
                    return ControlFlow::Break(());
                }
                Ok(None) => {
                    let _ = unsafe {
                        bound.live.publish::<false, X>(
                            ptr::addr_of_mut!((*bound.slot).entry).cast(),
                            id,
                            reply,
                            false,
                            native,
                        )
                    };
                    return ControlFlow::Break(());
                }
                Err(error) => {
                    let code = ErrorCode::from(Reject::from(error));
                    Pending::discard(reply, native.h3.h3_mut().reply(), (id.target(), None));
                    Ok(code)
                }
            },
            Err(error) => error,
        };
        bound.live.remove::<true>();
        let code = native.error(id, error);
        Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
        native.retired(id, false);
        ControlFlow::Break(())
    }
}
