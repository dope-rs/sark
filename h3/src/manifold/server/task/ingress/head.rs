use crate::{
    frame::ErrorCode,
    manifold::{
        self,
        encoder::{self, Encoder},
        requests,
        server::{
            self, deadline,
            deadline::state::State,
            failure, rotation,
            session::finish,
            task::{flow, pending},
        },
    },
};
use dope::core::{
    driver::{
        self,
        schedule::{
            app::{self, step},
            clock,
            ready::{self, task::owner},
        },
    },
    executor::task::{Fiber, Stream, context, storage::fixed::schedule::selected},
};
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    errors::Code,
    runtime::mux::{auth, router},
    stream::{Recv, Retain, release},
    wire::stream,
};
use o3::{
    buffer::{
        resident, segments,
        storage::{NonEmpty, Shared},
    },
    mem::{Lease, lease, quota, slot},
};
use sark_core::body::flow;
use sark_core::{
    body::{
        admit::{self, Length, Plan},
        credit,
    },
    deadline::timeline::Transition,
    decode::incoming,
    life::{self, Event, Outcome::Rejected},
    manifold::{
        Invoke, Route,
        stream::Boundary,
        task::{
            self,
            app::Spec,
            response::{self, StreamSlot},
        },
    },
    request,
    route::{self, Reject},
};
use sark_http::{
    field::metadata::{
        block,
        section::{
            self, rules,
            state::{RetainedHead, Selected},
            storage::Bytes,
        },
    },
    payload::response::{
        Method,
        dispatch::{self, chunk::Chunk},
    },
    request::Id,
};
use std::{
    borrow::BorrowMut, convert::Infallible, fmt, mem::MaybeUninit, num::NonZero, ops::ControlFlow,
    pin::Pin, task::Poll,
};

pub enum Outcome {
    Done,
    Reject(ErrorCode),
    Close(ErrorCode),
}

#[derive(Clone, Copy, Debug)]
pub enum InputWork {
    NeedInput,
    PollRequired,
}

pub trait Application<'d, const ID: u8>: Spec<'d, Target = server::Handle<'d, ID>> {
    type Task;
    type Queued: task::Storage<'d, Quotas = Self::Quotas>;
    type Quotas;

    fn poll_task<'plane, 'call, 'scope, 'turn, O, L, E, B, Auth>(
        selected: Lease<
            selected::State<
                'plane,
                'd,
                Self::Queued,
                server::Handle<'d, ID>,
                server::Handle<'d, ID>,
            >,
            lease::Open,
        >,
        context: context::Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quotas: &mut Self::Quotas,
        conns: router::Set<
            'scope,
            'd,
            Auth,
            server::Session<'d, Self, ID, L, E, O::Retention>,
            ID,
            B,
        >,
        life: &mut O,
        build: bool,
        parent: ready::Target<'d>,
        now: clock::Moment<'d>,
    ) -> step::Flow
    where
        'd: 'call,
        'turn: 'call,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: State<'d>,
        B: Retain<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>;

    type Incoming: incoming::Incoming;

    fn rejection(error: &task::Error<Self::Admission>) -> route::Reject;

    fn register(
        self: Pin<&Self>,
        owner: owner::Owner<Self::Target>,
    ) -> Result<(), Self::OwnerCause>;

    fn try_retire(
        self: Pin<&Self>,
        owner: owner::Owner<Self::Target>,
    ) -> Result<(), Self::RetireCause>;

    fn has_work(self: Pin<&Self>, scope: owner::Scope<Self::Target>) -> bool;

    fn cancel(self: Pin<&mut Self>, task: Self::Task);

    fn resume(self: Pin<&mut Self>, task: &Self::Task) -> ControlFlow<()>;

    fn h3_begin<'a, 'scope, G, O, D, B>(
        &self,
        head: RetainedHead<
            <Self::Plan as section::Policy>::Block,
            Selected<Self::Plan>,
            block::Plan,
        >,
        root: server::raw::Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<&'a mut MaybeUninit<Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        segments: &segments::raw::Header<NonEmpty<Shared<resident::State<'d>>>>,
        native: Head<'_, 'scope, 'd, Self::Plan, O, D, B, ID>,
        limit: usize,
        boundary: Boundary,
    ) -> Outcome
    where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: State<'d>,
        B: Recv;

    fn push_input<'a, 'scope, G, O, D, B>(
        root: server::raw::Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<slot::Occupied<'a, Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: Head<'_, 'scope, 'd, Self::Plan, O, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), Infallible>>,
        boundary: Boundary,
        request: credit::Limits,
        total: credit::Limits,
    ) -> Option<InputWork>
    where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: State<'d>,
        B: Recv;

    fn finish_input<'a, 'scope, G, O, D, B>(
        &self,
        root: server::raw::Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<slot::Occupied<'a, Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: Head<'_, 'scope, 'd, Self::Plan, O, D, B, ID>,
    ) where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: State<'d>,
        B: Recv;

    fn poll_input<'a, 'scope, G, O, D, B>(
        self: Pin<&mut Self>,
        root: server::raw::Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<slot::Occupied<'a, Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: Head<'_, 'scope, 'd, Self::Plan, O, D, B, ID>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: State<'d>,
        B: Recv;

    fn drive_tasks<'scope, 'turn, O, L, E, B, A>(
        self: Pin<&mut Self>,
        conns: router::Set<
            'scope,
            'd,
            A,
            server::Session<'d, Self, ID, L, E::State, O::Retention>,
            ID,
            B,
        >,
        life: &mut O,
        build: bool,
        parent: ready::Target<'d>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> quota::Admission<step::Flow>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: deadline::Policy<'d>,
        E::State: State<'d>,
        B: Retain<'d>,
        A: auth::Mode<'d, ID, Identity = id::Driver<'d>>;

    fn poll_fixed<
        'plane,
        'call,
        'scope,
        'turn,
        R,
        V,
        F,
        Case,
        O,
        L,
        E,
        B,
        Auth,
        const N: usize,
        const STREAM: bool,
    >(
        mut selected: Lease<
            selected::State<
                'plane,
                'd,
                Self::Queued,
                server::Handle<'d, ID>,
                server::Handle<'d, ID>,
                Case,
            >,
            lease::Open,
        >,
        mut context: context::Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quota: [&mut u32; N],
        conns: router::Set<
            'scope,
            'd,
            Auth,
            server::Session<'d, Self, ID, L, E, O::Retention>,
            ID,
            B,
        >,
        life: &mut O,
        build: bool,
        parent: ready::Target<'d>,
        now: clock::Moment<'d>,
    ) -> step::Flow
    where
        'd: 'call,
        'turn: 'call,
        F: Fiber<'d, Output = V>,
        V: dispatch::Response<'d, 'd, R, Infallible>,
        Case: Copy + selected::Variant<Self::Queued, Value = selected::Future<Case, F, Id<'d>>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: State<'d>,
        B: Retain<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        const {
            assert!(N <= 1);
        }
        let output = {
            let mut value = selected.parts_mut().0.value();
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            unsafe { context::raw::poll(future, context.admitted(permit)).0 }
        };
        let value = match output {
            Poll::Pending => {
                let requeue = context.take_requeue();
                drop(context);
                return pending::<true, _, _, _, ID>(selected, requeue, life, build, parent);
            }
            Poll::Ready(value) => value,
        };
        let request = selected.parts_mut().0.value().as_ref().get_ref().id;
        let queue = selected.parts_mut().0.owners();
        let target = if STREAM {
            let mut state = selected.into_parts().0;
            let target = *state.target();
            let vacant = unsafe { state.clear() };
            let _ = context.take_requeue();
            drop(context);
            drop(vacant.idle());
            target
        } else {
            let _ = context.take_requeue();
            drop(context);
            selected.into_parts().0.discard()
        };
        for rest in quota {
            *rest += 1;
        }
        if build {
            parent.wake();
        }
        let chosen = match conns.select_application(target.connection()) {
            Ok(chosen) => chosen,
            Err(_) => {
                let flow = flow(queue, build);
                drop(value);
                return flow;
            }
        };
        chosen.run(|state, mut conn| {
            let handle = target.connection();
            let flush = match state.requests.entries.entry(target.request()) {
                Ok(reply) => reply.reply_fixed::<R, V, _, _, _>(
                    &mut state.h3,
                    &mut state.deadline,
                    life,
                    &mut conn,
                    handle,
                    now,
                    request,
                    value,
                ),
                Err(error) => {
                    manifold::close_connection_scoped(&mut conn, error.code());
                    drop(value);
                    ControlFlow::Break(())
                }
            };
            if flush.is_continue() {
                state.flush_h3(life, &mut conn, handle);
            }
            let active = state.has_work();
            let due = state.deadline();
            conn.set_ready(active);
            conn.set_deadline(due);
        });
        flow(queue, build)
    }

    fn poll_stream<
        'plane,
        'call,
        'scope,
        'turn,
        R,
        V,
        F,
        Case,
        O,
        L,
        E,
        B,
        Auth,
        Tag,
        const N: usize,
    >(
        mut selected: Lease<
            selected::State<
                'plane,
                'd,
                Self::Queued,
                server::Handle<'d, ID>,
                server::Handle<'d, ID>,
                Case,
            >,
            lease::Open,
        >,
        mut context: context::Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        body_tag: Tag,
        quota: [&mut u32; N],
        conns: router::Set<
            'scope,
            'd,
            Auth,
            server::Session<'d, Self, ID, L, E, O::Retention>,
            ID,
            B,
        >,
        life: &mut O,
        build: bool,
        parent: ready::Target<'d>,
        now: clock::Moment<'d>,
    ) -> step::Flow
    where
        'd: 'call,
        'turn: 'call,
        F: Fiber<'d, Output = V>,
        V: dispatch::Response<'d, 'd, R, Infallible>,
        Case: Copy + selected::Variant<Self::Queued, Value = selected::Future<Case, F, Id<'d>>>,
        Tag: Copy + selected::Variant<Self::Queued, Value = task::Body<Tag, V::Stream>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: State<'d>,
        B: Retain<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        const {
            assert!(N <= 1);
        }
        let output = {
            let mut value = selected.parts_mut().0.value();
            let future = unsafe { value.as_mut().map_unchecked_mut(|value| &mut value.future) };
            unsafe { context::raw::poll(future, context.admitted(permit)).0 }
        };
        let value = match output {
            Poll::Pending => {
                let requeue = context.take_requeue();
                drop(context);
                return pending::<true, _, _, _, ID>(selected, requeue, life, build, parent);
            }
            Poll::Ready(value) => value,
        };
        let request = selected.parts_mut().0.value().as_ref().get_ref().id;
        let queue = selected.parts_mut().0.owners();
        let mut selected = selected.into_parts().0;
        let target = *selected.target();
        let vacant = unsafe { selected.clear() };
        let _ = context.take_requeue();
        drop(context);
        let entry = vacant.idle();
        if build {
            parent.wake();
        }
        let chosen = match conns.select_application(target.connection()) {
            Ok(chosen) => chosen,
            Err(_) => {
                let flow = flow(queue, build);
                drop(value);
                drop(entry);
                for rest in quota {
                    *rest += 1;
                }
                return flow;
            }
        };
        chosen.run(|state, mut conn| {
            let handle = target.connection();
            let flush = match state.requests.entries.entry(target.request()) {
                Ok(root) => root.reply_stream::<R, V, _, _, _, Tag, N>(
                    &mut state.h3,
                    &mut state.deadline,
                    life,
                    &mut conn,
                    handle,
                    now,
                    request,
                    value,
                    entry,
                    body_tag,
                    quota,
                ),
                Err(error) => {
                    manifold::close_connection_scoped(&mut conn, error.code());
                    drop(value);
                    drop(entry);
                    for rest in quota {
                        *rest += 1;
                    }
                    ControlFlow::Break(())
                }
            };
            if flush.is_continue() {
                state.flush_h3(life, &mut conn, handle);
            }
            conn.set_ready(state.has_work());
            conn.set_deadline(state.deadline());
        });
        flow(queue, build)
    }

    fn poll_body<'plane, 'call, 'scope, 'turn, S, Case, O, L, E, B, Auth, const N: usize>(
        mut selected: Lease<
            selected::State<
                'plane,
                'd,
                Self::Queued,
                server::Handle<'d, ID>,
                server::Handle<'d, ID>,
                Case,
            >,
            lease::Open,
        >,
        mut context: context::Context<'call, 'd>,
        permit: app::Permit<'turn, 'd>,
        quota: [&mut u32; N],
        conns: router::Set<
            'scope,
            'd,
            Auth,
            server::Session<'d, Self, ID, L, E, O::Retention>,
            ID,
            B,
        >,
        life: &mut O,
        build: bool,
        parent: ready::Target<'d>,
        now: clock::Moment<'d>,
    ) -> step::Flow
    where
        'd: 'call,
        'turn: 'call,
        S: Stream<'d>,
        S::Item: TryInto<Chunk<'d>>,
        <S::Item as TryInto<Chunk<'d>>>::Error: fmt::Debug,
        Case: Copy + selected::Variant<Self::Queued, Value = task::Body<Case, S>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: State<'d>,
        B: Retain<'d>,
        Auth: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
    {
        use crate::manifold::server::failure::Event::Response;

        const {
            assert!(N <= 1);
        }
        let output = {
            let mut value = selected.parts_mut().0.value();
            let fields = unsafe { value.as_mut().get_unchecked_mut() };
            let admit = context.admitted(permit);
            if fields.held {
                drop(admit);
                let requeue = context.take_requeue();
                drop(context);
                return pending::<false, _, _, _, ID>(selected, requeue, life, build, parent);
            }
            match unsafe { context::raw::poll_next(Pin::new_unchecked(&mut fields.stream), admit) }
            {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Some(item)) => {
                    fields.held = true;
                    Poll::Ready(Some(item.try_into()))
                }
                Poll::Ready(None) => Poll::Ready(None),
            }
        };
        let requeue = context.take_requeue();
        drop(context);
        let item = match output {
            Poll::Pending => {
                return pending::<true, _, _, _, ID>(selected, requeue, life, build, parent);
            }
            Poll::Ready(item) => item,
        };
        let queue = selected.parts_mut().0.owners();
        if let Some(item) = item {
            let mut entry = selected.into_parts().0.idle();
            let target = *entry.target();
            if build {
                parent.wake();
            }
            let item = match item {
                Ok(item) => item,
                Err(error) => {
                    life.failure(Response {
                        conn: target.connection(),
                        stream: target.stream(),
                        error: &error,
                    });
                    drop(error);
                    let chosen = match conns.select_application(target.connection()) {
                        Ok(chosen) => chosen,
                        Err(_) => {
                            let flow = flow(queue, build);
                            entry.discard();
                            for rest in quota {
                                *rest += 1;
                            }
                            return flow;
                        }
                    };
                    chosen.run(|state, mut conn| {
                        let handle = target.connection();
                        let flush = match state.requests.entries.entry(target.request()) {
                            Ok(root) => {
                                entry.discard();
                                for rest in quota {
                                    *rest += 1;
                                }
                                root.end_stream(
                                    &mut state.h3,
                                    &mut state.deadline,
                                    life,
                                    &mut conn,
                                    handle,
                                    now,
                                    Err(ErrorCode::Internal),
                                )
                            }
                            Err(error) => {
                                manifold::close_connection_scoped(&mut conn, error.code());
                                entry.discard();
                                for rest in quota {
                                    *rest += 1;
                                }
                                ControlFlow::Break(())
                            }
                        };
                        if flush.is_continue() {
                            state.flush_h3(life, &mut conn, handle);
                        }
                        conn.set_ready(state.has_work());
                        conn.set_deadline(state.deadline());
                    });
                    return flow(queue, build);
                }
            };
            let chosen = match conns.select_application(target.connection()) {
                Ok(chosen) => chosen,
                Err(_) => {
                    let flow = flow(queue, build);
                    drop(item);
                    entry.discard();
                    for rest in quota {
                        *rest += 1;
                    }
                    return flow;
                }
            };
            chosen.run(|state, mut conn| {
                let handle = target.connection();
                let flush = match state.requests.entries.entry(target.request()) {
                    Ok(root) => root.reply_chunk(
                        &mut state.h3,
                        &mut state.deadline,
                        life,
                        &mut conn,
                        handle,
                        now,
                        item,
                        entry,
                        quota,
                    ),
                    Err(error) => {
                        manifold::close_connection_scoped(&mut conn, error.code());
                        drop(item);
                        entry.discard();
                        for rest in quota {
                            *rest += 1;
                        }
                        ControlFlow::Break(())
                    }
                };
                if flush.is_continue() {
                    state.flush_h3(life, &mut conn, handle);
                }
                conn.set_ready(state.has_work());
                conn.set_deadline(state.deadline());
            });
        } else {
            let target = selected.into_parts().0.discard();
            for rest in quota {
                *rest += 1;
            }
            if build {
                parent.wake();
            }
            if let Ok(chosen) = conns.select_application(target.connection()) {
                chosen.run(|state, mut conn| {
                    let handle = target.connection();
                    let flush = match state.requests.entries.entry(target.request()) {
                        Ok(root) => root.end_stream(
                            &mut state.h3,
                            &mut state.deadline,
                            life,
                            &mut conn,
                            handle,
                            now,
                            Ok(()),
                        ),
                        Err(error) => {
                            manifold::close_connection_scoped(&mut conn, error.code());
                            ControlFlow::Break(())
                        }
                    };
                    if flush.is_continue() {
                        state.flush_h3(life, &mut conn, handle);
                    }
                    conn.set_ready(state.has_work());
                    conn.set_deadline(state.deadline());
                });
            }
        }
        flow(queue, build)
    }
}

pub struct Head<'a, 'scope, 'd, P, O, D, B, const ID: u8>
where
    P: rules::Policy,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>,
    O::Retention: release::Mode,
    D: State<'d>,
    B: Recv,
{
    pub(in crate::manifold) h3: &'a mut manifold::Session<'d, P, block::Plan>,
    pub(in crate::manifold) deadline: &'a mut D,
    pub(in crate::manifold) life: &'a mut O,
    pub(in crate::manifold) conn: &'a mut scope::Access<'scope, 'd, ID, B>,
    pub(in crate::manifold) handle: id::Handle<id::Driver<'d>, ID>,
    pub(in crate::manifold) now: clock::Moment<'d>,
}

impl<'scope, 'd, P, O, D, B, const ID: u8> Head<'_, 'scope, 'd, P, O, D, B, ID>
where
    P: rules::Policy,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: release::Mode,
    D: State<'d>,
    B: Recv,
{
    pub fn connection(&self) -> id::Handle<id::Driver<'d>, ID> {
        self.handle
    }

    pub fn start<C, A, G>(
        &mut self,
        input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID>,
        max: usize,
        length: Option<usize>,
        limit: usize,
        boundary: Boundary,
    ) -> Result<admit::Start, Outcome>
    where
        C: flow::raw::Buffer<'d>,
        A: Application<'d, ID, Plan = P>,
        G: credit::Origin,
    {
        let start = match Plan::new(C::INTAKE.retention(), max, Length::from_option(length))
            .try_start(limit, boundary)
        {
            Ok(start) => start,
            Err(error) => {
                if matches!(boundary, Boundary::End) {
                    self.input_end(input);
                }
                return Err(Outcome::Reject(ErrorCode::from(&error)));
            }
        };
        match self.admitted(input, boundary) {
            Ok(()) => Ok(start),
            Err(code) => Err(Outcome::Close(code)),
        }
    }

    pub fn admitted<A, G>(
        &mut self,
        input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID>,
        boundary: Boundary,
    ) -> Result<(), ErrorCode>
    where
        A: Application<'d, ID, Plan = P>,
        G: credit::Origin,
    {
        use sark_core::life::exchange::Id;

        use crate::manifold::server::deadline::Error;

        let id = input.id();
        let change = match boundary {
            Boundary::More => Transition::HeadAdmitted,
            Boundary::End => Transition::InputAdmitted,
        };
        D::transition(self.deadline, id, change, self.now).map_err(Error::code)?;
        let flow = Id::new(self.handle, id.stream_id());
        self.life.observe(Event::HeadAdmitted(flow));
        if matches!(boundary, Boundary::End) {
            self.life.observe(Event::InputFinished(flow));
        }
        Ok(())
    }

    pub fn input_end<A, G>(&mut self, input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID>)
    where
        A: Application<'d, ID, Plan = P>,
        G: credit::Origin,
    {
        use sark_core::life::exchange::Id;

        self.life.observe(Event::InputFinished(Id::new(
            self.handle,
            input.id().stream_id(),
        )));
    }

    pub fn evidence<'a, A, G>(
        &'a mut self,
        input: &server::raw::Input<'_, 'd, A, O::Retention, G, ID>,
    ) -> O::Body<'a>
    where
        A: Application<'d, ID, Plan = P>,
        G: credit::Origin,
    {
        use sark_core::life::exchange::Id;

        self.life.body(Id::new(self.handle, input.id().stream_id()))
    }

    pub fn ready(&mut self, id: requests::Id) -> Result<(), ErrorCode> {
        use crate::manifold::server::deadline::Error;

        D::transition(self.deadline, id, Transition::ResponseReady, self.now).map_err(Error::code)
    }

    pub fn encoder<'a, 's>(
        &'a mut self,
        id: requests::Id,
        method: Method,
        output: slot::raw::Vacant<'s, encoder::Pending<'d, O::Retention>>,
        state: response::State,
    ) -> Encoder<'a, 's, 'd, P, (), O, id::Handle<id::Driver<'d>, ID>> {
        Encoder::new::<O, id::Handle<id::Driver<'d>, ID>>(
            self.h3.h3_mut(),
            id.target(),
            method,
            output,
            state,
        )
    }

    pub(in crate::manifold) fn dispatch<'body, 'out, R, S, Q, Storage>(
        &mut self,
        id: requests::Id,
        method: Method,
        body: slot::Occupied<
            'body,
            flow::raw::Receiver<
                'd,
                Q::Body,
                (),
                Infallible,
                admit::Buffered,
                <Q::Body as flow::raw::Buffer<'d>>::Parts,
            >,
        >,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        app: &S,
        storage: Storage,
        output: slot::raw::Vacant<'out, encoder::Pending<'d, O::Retention>>,
    ) -> Result<
        (
            slot::Occupied<'out, encoder::Pending<'d, O::Retention>>,
            Storage::Owner,
        ),
        Result<ErrorCode, crate::conn::Error>,
    >
    where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Storage: StreamSlot<R::Stream<'d>>,
        Q: route::Schema,
        'd: 'body,
        Q::Body: flow::raw::Buffer<'d> + 'body,
    {
        match self.ready(id) {
            Err(code) => {
                self.close(code);
                drop(head);
                drop(body);
                Err(Ok(code))
            }
            Ok(()) => match flow::raw::Receiver::complete(body) {
                Ok(mut value) => {
                    let response = self
                        .encoder(
                            id,
                            method,
                            output,
                            response::State::Complete(life::Outcome::Completed),
                        )
                        .dispatch::<R, S, _, Storage>(
                            head,
                            BorrowMut::borrow_mut(&mut value),
                            app,
                            storage,
                        );
                    drop(value);
                    response
                }
                Err(failed) => {
                    let (body, _error) = failed.into_parts();
                    let code = ErrorCode::from(Reject::Unavailable);
                    drop(head);
                    drop(body);
                    Err(Ok(code))
                }
            },
        }
    }

    pub fn close(&mut self, code: ErrorCode) {
        manifold::close_connection_scoped(self.conn, code);
    }

    pub(in crate::manifold) fn started(&mut self, id: requests::Id) {
        use sark_core::life::exchange::Id;

        self.life
            .observe(Event::TaskAdmitted(Id::new(self.handle, id.stream_id())));
        if let Err(error) = D::transition(self.deadline, id, Transition::HandlerStarted, self.now) {
            self.close(error.code());
        }
    }

    pub(in crate::manifold) fn error(
        &mut self,
        id: requests::Id,
        error: Result<ErrorCode, crate::conn::Error>,
    ) -> ErrorCode {
        match error {
            Ok(code) => code,
            Err(error) => failure::response(self.life, self.handle, id, error),
        }
    }

    pub(in crate::manifold) fn reject_input(
        &mut self,
        id: requests::Id,
        code: ErrorCode,
    ) -> Option<Handle<'scope>> {
        let resident = match self.h3.bind(self.conn, id.local()) {
            Ok(resident) => resident,
            Err(error) => {
                self.close(error.code());
                return None;
            }
        };
        if let Err(error) = self.h3.ingress().reject(self.conn, id.stream_id()) {
            self.life.diagnostic(&error);
            self.close(error.code());
            return None;
        }
        let code = Code::from_u16(code.wire_code());
        if let Err(error) = self.conn.try_stop(resident, code) {
            let error: manifold::Error = error.into();
            self.close(error.code());
            return None;
        }
        Some(resident)
    }

    pub(in crate::manifold) fn rejected(
        &mut self,
        id: requests::Id,
        resident: Handle<'scope>,
        code: ErrorCode,
    ) {
        use crate::manifold::owners::Projection;

        Projection::new(self.life, self.handle).reset_bound(self.conn, resident, code);
        self.retired(id, false);
    }

    pub(in crate::manifold) fn retired(&mut self, id: requests::Id, retained: bool) {
        use sark_core::life::exchange::Id;

        let retired = if retained {
            finish::retained(self.deadline, id, self.now)
        } else {
            finish::removed(self.h3, self.deadline, self.now, self.conn, id, false)
        };
        Id::new(self.handle, id.stream_id()).retire(self.life, Rejected);
        if let Err(error) = retired {
            self.close(error.code());
        }
    }

    pub(in crate::manifold) fn reject_task<A: Application<'d, ID>>(
        &mut self,
        id: requests::Id,
        retained: bool,
        error: task::Error<A::Admission>,
    ) {
        use crate::manifold::owners::Projection;

        let code = match A::rejection(&error) {
            Reject::Unavailable | Reject::PayloadTooLarge => ErrorCode::ExcessiveLoad,
            Reject::BadRequest => ErrorCode::Message,
            Reject::Internal => ErrorCode::Internal,
        };
        Projection::new(self.life, self.handle).reset(self.conn, id.target(), code);
        self.retired(id, retained);
    }
}
