use crate::{
    frame::ErrorCode,
    manifold::{
        encoder::Pending,
        owners::Projection,
        requests,
        server::{self, deadline::state, failure, task::ingress::head},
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
    decode::incoming,
    life::{self, Event, Outcome},
    manifold::{
        Invoke, Route,
        task::{self, Body, response::StreamSlot},
    },
    request,
    route::Schema,
};
use sark_http::field::metadata::section::storage::Bytes;
use std::{convert::Infallible, mem::MaybeUninit, num::NonZero, ops::ControlFlow, pin::Pin, ptr};

/// The original final task storage for a response that actually supplies a Stream.
pub struct Streams<'slot, 'brand, 'd, Flat, Case, const ID: u8, const N: usize> {
    scope: Scope<
        'brand,
        Pin<
            &'slot mut schedule::Pool<
                'd,
                Flat,
                KeyTag<ID>,
                server::Handle<'d, ID>,
                server::Handle<'d, ID>,
            >,
        >,
    >,
    quota: [&'slot mut u32; N],
    target: server::Handle<'d, ID>,
    parent: RootWaker<'d>,
    tag: Case,
}

impl<'slot, 'brand, 'd, Flat, Case, S, const ID: u8, const N: usize> StreamSlot<S>
    for Streams<'slot, 'brand, 'd, Flat, Case, ID, N>
where
    Case: schedule::raw::Variant<Flat, Value = Body<Case, S>>,
{
    type Owner = Result<
        Option<(
            fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>,
            schedule::raw::Record<
                'slot,
                'd,
                Flat,
                server::Handle<'d, ID>,
                schedule::raw::Attached<'slot, 'd, server::Handle<'d, ID>>,
                Case,
            >,
            [&'slot mut u32; N],
        )>,
        queue::Error<server::Handle<'d, ID>>,
    >;

    fn insert(mut self, source: Option<S>) -> Self::Owner {
        const {
            assert!(N <= 1);
        }
        let Some(source) = source else {
            return Ok(None);
        };
        if self.quota.first().is_some_and(|rest| **rest == 0) {
            drop(source);
            return Err(Task(Error::Capacity {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }));
        }
        let admit = match self
            .scope
            .into_admit(Owner::from(self.target.connection()), self.parent)
        {
            Ok(admit) => admit,
            Err(error) => {
                drop(source);
                return Err(error);
            }
        };
        let (id, state) = admit.install::<Case>(
            Body {
                tag: self.tag,
                held: true,
                stream: source,
            },
            self.target,
        );
        for rest in self.quota.iter_mut() {
            **rest -= 1;
        }
        Ok(Some((id, state.idle(), self.quota)))
    }
}

impl<'slot, 'brand, 'd, Flat, Case, const ID: u8, const N: usize>
    Streams<'slot, 'brand, 'd, Flat, Case, ID, N>
{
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
        A: server::raw::Application<'d, ID>,
        M: release::Mode,
        O: credit::Origin,
    >(
        bound: server::raw::Input<'a, 'd, A, M, O, ID>,
        input: credit::raw::Loan<
            slot::Occupied<
                'a,
                incoming::raw::Buffered<
                    T,
                    <Q::Head as request::Projection<Q>>::Data<Bytes>,
                    flow::raw::Receiver<'d, Q::Body, (), Infallible, admit::Buffered>,
                >,
            >,
            O,
        >,
        app: &S,
        scope: Scope<
            'brand,
            Pin<
                &'slot mut schedule::Pool<
                    'd,
                    Flat,
                    KeyTag<ID>,
                    server::Handle<'d, ID>,
                    server::Handle<'d, ID>,
                >,
            >,
        >,
        quota: [&'slot mut u32; N],
        parent: RootWaker<'d>,
        tag: Case,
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
        Flat: task::Storage<'d>,
        Case: schedule::raw::Variant<Flat, Value = task::Body<Case, R::Stream<'d>>>,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        use server::Handle;
        use task::Error::Admission;
        let id = bound.id();
        let storage = Self {
            scope,
            quota,
            target: Handle::from_request(native.handle, id),
            parent,
            tag,
        };
        let (head, body) = incoming::raw::Buffered::take(input);
        let body = {
            let mut evidence = native.evidence(&bound);
            body.admit(ledger, &mut evidence)
        };
        let mut output = MaybeUninit::uninit();
        let response = native.dispatch::<R, S, Q, _>(
            id,
            bound.method(),
            body,
            head,
            app,
            storage,
            slot::raw::Vacant::new(&mut output),
        );
        let place = unsafe { ptr::addr_of_mut!((*bound.slot).entry) };
        let error = match response {
            Ok((reply, stored)) => {
                match stored.map_err(|error| ErrorCode::from(Admission(error).rejection())) {
                    Ok(Some((task, entry, quota))) => {
                        let flow = Id::new(native.handle, id.stream_id());
                        native.life.observe(Event::TaskAdmitted(flow));
                        native.life.observe(Event::TaskPollReady(flow));
                        let cancel = native.h3.ingress().cancelled(
                            native.conn,
                            id.stream_id(),
                            native.life,
                            native.handle,
                        );
                        if !matches!(cancel, Ok(false)) {
                            let _ = task::Storage::discard(entry, quota);
                            drop(task);
                            Pending::discard(reply, native.h3.h3_mut(), id);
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
                                place, id, reply, task, entry, quota, native,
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
