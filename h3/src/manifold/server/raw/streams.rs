use crate::{
    conn::io::replies::Pending,
    frame::ErrorCode,
    manifold::{
        owners::Projection,
        requests,
        server::{
            self, deadline, failure,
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
use dope_quic::{
    conn::id,
    stream::{Recv, release},
    wire::stream,
};
use o3::{base::num::Epoch, depot::arena::slab::external, mem::slot};
use sark_core::{
    body::{admit, credit, flow},
    decode,
    life::{self, Event, Outcome},
    manifold::{
        Invoke, Route,
        task::{self, Body, response::StreamSlot},
    },
    route::Schema,
};
use std::{convert::Infallible, mem::MaybeUninit, num::NonZero, ops::ControlFlow, pin::Pin, ptr};

pub(super) type Installed<'slot, 'quota, 'd, Task, Flat, Case, const ID: u8, const N: usize> = (
    Task,
    schedule::raw::Record<
        'slot,
        'd,
        Flat,
        server::Handle<'d, ID>,
        schedule::raw::Attached<'slot, 'd, server::Handle<'d, ID>>,
        Case,
    >,
    task::Quota<'quota, N>,
);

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
            Installed<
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
            mut quota,
            parent,
            tag,
        } = self.tasks;
        let admit = match Tasks::<_, Case, ID, N>::admit(scope, &quota, parent, self.target) {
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
        for rest in quota.iter_mut() {
            **rest -= 1;
        }
        Ok(Some((id, state.idle(), task::Quota::new(quota))))
    }
}

impl<'slot, 'brand, 'd, Flat, Case, const ID: u8, const N: usize>
    Tasks<'slot, 'brand, 'd, Flat, Case, ID, N>
{
    pub(super) fn admit(
        scope: Scope<'brand, Pin<&'slot mut Pool<'d, Flat, ID>>>,
        quota: &[&mut u32; N],
        parent: RootWaker<'d>,
        target: server::Handle<'d, ID>,
    ) -> Result<Admission<'slot, 'brand, 'd, Flat, ID>, queue::Error<server::Handle<'d, ID>>> {
        const {
            assert!(N <= 1);
        }
        if quota.first().is_some_and(|left| **left == 0) {
            return Err(Task(Error::Capacity {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }));
        }
        scope.into_admit(Owner::from(target.connection()), parent)
    }

    /// # Safety
    /// The product is this root's initialized Ready variant and uses the supplied task scope.
    pub unsafe fn open<
        'a,
        'scope,
        R,
        S,
        Q,
        T: Copy,
        L,
        D,
        B,
        A,
        M: release::Mode,
        O: credit::Origin,
    >(
        self,
        bound: server::raw::Input<'a, 'd, A, M, O, ID>,
        input: credit::raw::Loan<
            slot::Occupied<'a, super::input::Buffered<'d, T, Q, admit::Buffered>>,
            O,
        >,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        A: server::raw::Application<
                'd,
                ID,
                Queued = Flat,
                Task = fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>,
            >,
        Case: schedule::raw::Variant<Flat, Value = task::Body<Case, R::Stream<'d>>>,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: deadline::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        use server::Handle;
        use task::Error::Admission;
        let id = bound.id();
        let storage = Streams {
            tasks: self,
            target: Handle::from_request(native.handle, id),
        };
        let (head, body) = decode::raw::Buffered::take(input);
        let body = {
            let mut evidence = native.evidence(&bound);
            body.admit(ledger, &mut evidence)
        };
        let mut output = MaybeUninit::uninit();
        let response = native.dispatch::<R, S, Q, _>(
            id,
            bound.method(),
            (head, body),
            app,
            storage,
            slot::raw::Vacant::new(&mut output),
        );
        let place = unsafe { ptr::addr_of_mut!((*bound.slot).entry) };
        let error = match response {
            Ok((reply, stored)) => {
                match stored.map_err(|error| ErrorCode::from(Admission(error).rejection())) {
                    Ok(Some(installed)) => {
                        let flow = Id::new(native.handle, id.stream_id());
                        native.life.observe(Event::TaskAdmitted(flow));
                        native.life.observe(Event::TaskPollReady(flow));
                        let cancel = ingress::cancelled(native, id);
                        if !matches!(cancel, Ok(false)) {
                            let (task, entry, quota) = installed;
                            let _ = quota.discard(entry);
                            drop(task);
                            Pending::discard(reply, native.h3.h3_mut().reply(), id.target());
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
                            let _ = bound.live.stream::<false, _, _, _, _, _, N>(
                                place, id, reply, installed, native,
                            );
                        }
                        return ControlFlow::Break(());
                    }
                    Ok(None) => {
                        let _ = unsafe {
                            bound.live.publish::<false, _, _, _>(
                                place.cast(),
                                id,
                                reply,
                                false,
                                native,
                            )
                        };
                        return ControlFlow::Break(());
                    }
                    Err(code) => {
                        native.h3.h3_mut().reply().discard(id.target());
                        drop(reply);
                        Ok(code)
                    }
                }
            }
            Err(error) => error,
        };
        bound.live.remove();
        let code = native.error(id, error);
        Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
        native.retired(id, false);
        ControlFlow::Break(())
    }
}
