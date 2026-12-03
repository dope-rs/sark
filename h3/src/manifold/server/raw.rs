use crate::{
    conn::io::{replies, write::plan::Plan},
    frame::ErrorCode,
    manifold::{
        self, Phase,
        encoder::{Encoder, Pending},
        owners::Projection,
        requests::{
            self, Error, Tag,
            duplex::{Response, State},
            exchange::Stop,
        },
        server::{
            self, deadline,
            deadline::state,
            failure, rotation, session,
            session::finish,
            startup,
            task::ingress::head::{self, InputWork},
            task::{flow, pending},
        },
    },
};
use dope::core::executor::task::storage::fixed;
use dope::core::executor::task::storage::fixed::schedule::ready::owned;
use dope::core::{
    driver::{
        self,
        route::KeyTag,
        schedule::{
            app::{self, step},
            clock,
            clock::timer::Timer,
            ready::{self, task::owner},
        },
    },
    executor::task::{
        Fiber, Stream, context,
        context::wake::RootWaker,
        storage::{
            Scope,
            fixed::schedule::{self, queue},
        },
    },
};
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    runtime::mux::{auth, router},
    stream::{Recv, Retain, release},
    wire::stream,
};
use o3::{
    alloc,
    buffer::{
        hold::evidence::{Off, On},
        resident, segments, storage, write,
    },
    depot::{
        self,
        arena::{
            hash,
            hash::{
                errors,
                runtime::{
                    self, Map,
                    entry::{self, Live},
                },
            },
            slab::key,
        },
        index::Initialized,
        queue::links::{self, Hook},
    },
    mem::{self, Lease, Rejected, Return, lease, quota, slot},
};
use o3::{base::num::Epoch, depot::arena::slab::external};
use sark_core::{
    body::{
        self,
        admit::{self, Start},
        credit::{self, Discard},
        flow,
    },
    deadline::timeline::Transition,
    decode::incoming::{self, Incoming as _},
    duplex::{
        self, Construct, Session,
        input::{self, Buffer, Feed, PushError, Take, Work},
        machine::{After, End, Transaction, Violation},
    },
    life::{self, Event, Outcome, audit::Snapshot, exchange},
    manifold::{
        Invoke, Route,
        stream::Boundary,
        task::response::{self, State::Complete},
        task::{self, app::Spec},
    },
    request,
    route::{self, Own, Project, Schema},
};
use sark_http::{
    field::metadata::{
        block,
        section::{
            self,
            state::{RetainedHead, Selected},
            storage::Bytes,
        },
    },
    owner::{Change, Effect, cause::Acquire},
    payload::response::{Method, dispatch, dispatch::chunk::Chunk, status::Code},
    request::Id,
};
use std::{
    convert::Infallible,
    fmt::Debug,
    marker::PhantomData,
    mem::{MaybeUninit, align_of, size_of},
    num::NonZero,
    ops::ControlFlow,
    pin::Pin,
    ptr::{self, NonNull},
    task::Poll,
};

pub trait Application<'d, const ID: u8>: Spec<'d, Target = server::Handle<'d, ID>> {
    type Task;
    type Queued: task::Storage<'d, Quotas = Self::Quotas>;
    type Quotas;

    fn poll_task<'plane, 'call, 'scope, 'turn, O, L, E, B, Auth>(
        selected: Lease<
            schedule::raw::Record<
                'plane,
                'd,
                Self::Queued,
                server::Handle<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Handle<'d, ID>>,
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
        E: state::State<'d>,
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
        segments: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
        native: &mut head::Head<'_, 'scope, 'd, Self, O, D, B, ID>,
        limit: usize,
        boundary: Boundary,
    ) where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: state::State<'d>,
        B: Recv;

    fn push_input<'a, 'scope, G, O, D, B>(
        &self,
        root: server::raw::Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<slot::Occupied<'a, Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: &mut head::Head<'_, 'scope, 'd, Self, O, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), Infallible>>,
        bytes: usize,
        boundary: Boundary,
        request: credit::Limits,
        total: credit::Limits,
    ) where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: state::State<'d>,
        B: Retain<'d>;

    fn finish_input<'a, 'scope, G, O, D, B>(
        &self,
        root: server::raw::Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<slot::Occupied<'a, Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: &mut head::Head<'_, 'scope, 'd, Self, O, D, B, ID>,
    ) where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: state::State<'d>,
        B: Recv;

    fn poll_input<'a, 'scope, G, O, D, B>(
        self: Pin<&mut Self>,
        root: server::raw::Input<'a, 'd, Self, O::Retention, G, ID>,
        input: credit::raw::Loan<slot::Occupied<'a, Self::Incoming>, G>,
        ledger: &mut credit::raw::Ledger<'_, G>,
        native: &mut head::Head<'_, 'scope, 'd, Self, O, D, B, ID>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        Self: 'a,
        G: credit::Origin,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        D: state::State<'d>,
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
        E::State: state::State<'d>,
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
            schedule::raw::Record<
                'plane,
                'd,
                Self::Queued,
                server::Handle<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Handle<'d, ID>>,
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
        Case: Copy
            + schedule::raw::Variant<Self::Queued, Value = schedule::raw::Future<Case, F, Id<'d>>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: state::State<'d>,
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
        let chosen = match conns.select(target.connection()) {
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
                Ok(reply) => {
                    let mut native = head::Head {
                        h3: &mut state.h3,
                        deadline: &mut state.deadline,
                        life,
                        conn: &mut conn,
                        handle,
                        now,
                    };
                    let mut selected = reply;
                    'reply: {
                        let value = value;
                        use life::exchange::Id;
                        let id = selected.id();
                        let place = ptr::from_mut(selected.entry.get_mut());
                        let slot = selected;
                        let entry = unsafe { ptr::addr_of_mut!((*place).entry) };
                        let flow = Id::new(native.handle, id.stream_id());
                        let closing;
                        let prepared = 'prepare: {
                            match unsafe { &mut *entry } {
                                Entry::Active(task) => {
                                    closing = false;
                                    let task = unsafe { ptr::from_mut(task).read() };
                                    unsafe { stop(entry) };
                                    drop(task);
                                    native.life.observe(Event::TaskPollReady(flow));
                                    let cancel = native.h3.ingress().cancelled(
                                        native.conn,
                                        id.stream_id(),
                                        native.life,
                                        native.handle,
                                    );
                                    if !matches!(cancel, Ok(false)) {
                                        break 'reply slot.finish(
                                            &mut native,
                                            id,
                                            closing,
                                            Ok(Outcome::Cancelled),
                                            cancel.err(),
                                        );
                                    }
                                    if let Err(error) = E::transition(
                                        native.deadline,
                                        id,
                                        Transition::ResponseReady,
                                        native.now,
                                    ) {
                                        break 'prepare Err(error.code());
                                    }
                                    let method = unsafe { ptr::addr_of!((*place).method).read() };
                                    let owner = unsafe { vacant(entry.cast::<u8>()) };
                                    let writer = Encoder::new::<O, id::Handle<id::Driver<'d>, ID>>(
                                        native.h3.h3_mut(),
                                        id.target(),
                                        method,
                                        owner,
                                        Complete(Outcome::Completed),
                                    );
                                    let reply = match writer.consume::<R, V, ()>(request, value, ())
                                    {
                                        Ok((reply, _)) => reply,
                                        Err(error) => {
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
                                current @ (Entry::Response(_) | Entry::Closing(_)) => {
                                    closing = matches!(current, Entry::Closing(_));
                                    unsafe { stop(entry) };
                                    let owner = unsafe {
                                        vacant::<Pending<'d, O::Retention>>(entry.cast::<u8>())
                                            .assume_init()
                                    };
                                    drop(value);
                                    Pending::discard(owner, native.h3.h3_mut(), id);
                                    Err(ErrorCode::Internal)
                                }
                                Entry::Responding(code) => {
                                    let code = *code;
                                    closing = true;
                                    unsafe { stop(entry) };
                                    drop(value);
                                    let cancel = native.h3.ingress().cancelled(
                                        native.conn,
                                        id.stream_id(),
                                        native.life,
                                        native.handle,
                                    );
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
                                    let owner = unsafe { vacant(entry.cast::<u8>()) };
                                    native.status(owner, id, method, code)
                                }
                                _ => break 'reply ControlFlow::Break(()),
                            }
                        };
                        match prepared {
                            Ok(owner) => unsafe {
                                slot.send_reply(entry.cast(), id, owner, closing, &mut native)
                            },
                            Err(code) => slot.finish(&mut native, id, closing, Err(code), None),
                        }
                    }
                }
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
            schedule::raw::Record<
                'plane,
                'd,
                Self::Queued,
                server::Handle<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Handle<'d, ID>>,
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
        Case: Copy
            + schedule::raw::Variant<Self::Queued, Value = schedule::raw::Future<Case, F, Id<'d>>>,
        Tag: Copy + schedule::raw::Variant<Self::Queued, Value = task::Body<Tag, V::Stream>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: state::State<'d>,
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
        let mut entry = vacant.idle();
        if build {
            parent.wake();
        }
        let chosen = match conns.select(target.connection()) {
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
                Ok(root) => {
                    let mut native = head::Head {
                        h3: &mut state.h3,
                        deadline: &mut state.deadline,
                        life,
                        conn: &mut conn,
                        handle,
                        now,
                    };
                    let mut selected = root;
                    'reply: {
                        use life::exchange::Id;
                        let id = selected.id();
                        let place = ptr::from_mut(selected.entry.get_mut());
                        let root = unsafe { ptr::addr_of_mut!((*place).entry) };
                        let task = match unsafe { &mut *root } {
                            Entry::Active(task) => unsafe { ptr::from_mut(task).read() },
                            _ => {
                                drop(value);
                                drop(entry);
                                for rest in quota {
                                    *rest += 1;
                                }
                                break 'reply ControlFlow::Break(());
                            }
                        };
                        unsafe { stop(root) };
                        let flow = Id::new(native.handle, id.stream_id());
                        native.life.observe(Event::TaskPollReady(flow));
                        let cancel = native.h3.ingress().cancelled(
                            native.conn,
                            id.stream_id(),
                            native.life,
                            native.handle,
                        );
                        if !matches!(cancel, Ok(false)) {
                            drop(value);
                            drop(entry);
                            for rest in quota {
                                *rest += 1;
                            }
                            drop(task);
                            break 'reply selected.finish(
                                &mut native,
                                id,
                                false,
                                Ok(Outcome::Cancelled),
                                cancel.err(),
                            );
                        }
                        if let Err(error) = E::transition(
                            native.deadline,
                            id,
                            Transition::ResponseReady,
                            native.now,
                        ) {
                            drop(value);
                            drop(entry);
                            for rest in quota {
                                *rest += 1;
                            }
                            drop(task);
                            break 'reply selected.finish(
                                &mut native,
                                id,
                                false,
                                Err(error.code()),
                                None,
                            );
                        }
                        let method = unsafe { ptr::addr_of!((*place).method).read() };
                        let owner = unsafe { self::vacant(root.cast::<u8>()) };
                        let writer = Encoder::new::<O, id::Handle<id::Driver<'d>, ID>>(
                            native.h3.h3_mut(),
                            id.target(),
                            method,
                            owner,
                            Complete(Outcome::Completed),
                        );
                        let error = 'failed: {
                            let reply;
                            let source;
                            {
                                match writer.consume::<R, V, _>(
                                    request,
                                    value,
                                    (entry.borrow::<Tag>(), body_tag, true),
                                ) {
                                    Ok(output) => (reply, source) = output,
                                    Err(error) => break 'failed error,
                                }
                            }
                            let owner = reply;
                            'no_stream: {
                                {
                                    let source = source;
                                    match source {
                                        Some(source) => drop(source.into_uninit()),
                                        None => break 'no_stream,
                                    }
                                }
                                let entry = unsafe { entry.assume_init::<Tag>() };
                                break 'reply unsafe {
                                    selected.stream(
                                        root,
                                        id,
                                        owner,
                                        task,
                                        entry,
                                        quota,
                                        &mut native,
                                    )
                                };
                            }
                            drop(entry);
                            for rest in quota {
                                *rest += 1;
                            }
                            drop(task);
                            break 'reply unsafe {
                                selected.send_reply(root.cast(), id, owner, false, &mut native)
                            };
                        };
                        let code = failure::response(native.life, native.handle, id, error);
                        drop(entry);
                        for rest in quota {
                            *rest += 1;
                        }
                        drop(task);
                        selected.finish(&mut native, id, false, Err(code), None)
                    }
                }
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
            schedule::raw::Record<
                'plane,
                'd,
                Self::Queued,
                server::Handle<'d, ID>,
                owned::Dequeued<'plane, 'd, server::Handle<'d, ID>>,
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
        <S::Item as TryInto<Chunk<'d>>>::Error: Debug,
        Case: Copy + schedule::raw::Variant<Self::Queued, Value = task::Body<Case, S>>,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        O::Retention: release::Mode,
        L: rotation::Policy<'d>,
        E: state::State<'d>,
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
                    let chosen = match conns.select(target.connection()) {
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
                                    &mut head::Head {
                                        h3: &mut state.h3,
                                        deadline: &mut state.deadline,
                                        life,
                                        conn: &mut conn,
                                        handle,
                                        now,
                                    },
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
            let chosen = match conns.select(target.connection()) {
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
                    Ok(root) => {
                        let mut native = head::Head {
                            h3: &mut state.h3,
                            deadline: &mut state.deadline,
                            life,
                            conn: &mut conn,
                            handle,
                            now,
                        };
                        let mut selected = root;
                        'reply: {
                            let item = item;
                            use life::exchange::Id;
                            use sark_core::life::owners::Projection;
                            let id = selected.id();
                            let place = ptr::from_mut(&mut selected.entry.get_mut().entry);
                            let task = match unsafe { &mut *place } {
                                Entry::Streaming(task) => unsafe { ptr::from_mut(task).read() },
                                _ => {
                                    entry.discard();
                                    for rest in quota {
                                        *rest += 1;
                                    }
                                    break 'reply ControlFlow::Break(());
                                }
                            };
                            unsafe { stop(place) };
                            let flow = Id::new(native.handle, id.stream_id());
                            let cancel = native.h3.ingress().cancelled(
                                native.conn,
                                id.stream_id(),
                                native.life,
                                native.handle,
                            );
                            let outcome = 'send: {
                                if !matches!(cancel, Ok(false)) {
                                    break 'send Ok(Outcome::Cancelled);
                                }
                                let plan = match replies::try_data(item) {
                                    Ok(plan) => plan,
                                    Err((error, item)) => {
                                        let code = failure::response(
                                            native.life,
                                            native.handle,
                                            id,
                                            error,
                                        );
                                        drop(item);
                                        break 'send Err(code);
                                    }
                                };
                                let owner = unsafe { vacant(place.cast::<u8>()) }.insert(plan);
                                let sent = if O::STREAM_CHARGE {
                                    native
                                        .h3
                                        .h3_mut()
                                        .reply()
                                        .send_with::<On, _>(id.target(), (owner, Boundary::More))
                                        .map(Some)
                                } else {
                                    native
                                        .h3
                                        .h3_mut()
                                        .reply()
                                        .send_with::<Off, _>(id.target(), (owner, Boundary::More))
                                        .map(|_| None)
                                };
                                let charge =
                                    match sent {
                                        Ok(charge) => charge,
                                        Err((error, (owner, _)))
                                            if native.h3.h3().queues.is_pressure(&error) =>
                                        {
                                            drop(owner.into_uninit());
                                            unsafe {
                                                ptr::addr_of_mut!(
                            (*place.cast::<Payload<Plan<Chunk<'d>>, Self::Task>>()).other
                        )
                                                .write(task);
                                                place.cast::<Entry>().write(Entry::Chunk((), ()));
                                            }
                                            drop(entry);
                                            selected.queue::<true, false>();
                                            break 'reply if native.conn.view().is_closing() {
                                                ControlFlow::Break(())
                                            } else {
                                                ControlFlow::Continue(())
                                            };
                                        }
                                        Err((error, (owner, _))) => {
                                            let code = failure::response(
                                                native.life,
                                                native.handle,
                                                id,
                                                error,
                                            );
                                            drop(owner);
                                            break 'send Err(code);
                                        }
                                    };
                                if let Some([charge]) = charge {
                                    Projection::new(native.life).apply(Effect::new(
                                        flow,
                                        charge,
                                        Change::StagingAcquired(Acquire::StreamChunk),
                                    ));
                                }
                                unsafe { place.write(Entry::Streaming(task)) };
                                entry.value().clear_held();
                                entry.wake();
                                selected.idle();
                                break 'reply if native.conn.view().is_closing() {
                                    ControlFlow::Break(())
                                } else {
                                    ControlFlow::Continue(())
                                };
                            };
                            entry.discard();
                            for rest in quota {
                                *rest += 1;
                            }
                            drop(task);
                            selected.finish(&mut native, id, false, outcome, cancel.err())
                        }
                    }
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
            if let Ok(chosen) = conns.select(target.connection()) {
                chosen.run(|state, mut conn| {
                    let handle = target.connection();
                    let flush = match state.requests.entries.entry(target.request()) {
                        Ok(root) => root.end_stream(
                            &mut head::Head {
                                h3: &mut state.h3,
                                deadline: &mut state.deadline,
                                life,
                                conn: &mut conn,
                                handle,
                                now,
                            },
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

/// Allocation-free state of one resident HTTP/3 request.
#[repr(u8)]
pub(in crate::manifold) enum Entry<I = (), C = (), D = (), T = (), R = (), B = ()> {
    Reserved,
    Incoming(I),
    Responding(C),
    Duplex(D),
    Active(T),
    Streaming(T),
    Initial(R, T),
    Chunk(B, T),
    Finishing,
    Response(R),
    Closing(R),
    Stopped,
}

const _: [(); 1] = [(); size_of::<Entry>()];
const _: [(); 1] = [(); align_of::<Entry>()];

impl<I, C, D, T, R, B> Entry<I, C, D, T, R, B> {
    pub(in crate::manifold) const fn phase(&self) -> Phase {
        match self {
            Self::Reserved => Phase::Reserved,
            Self::Incoming(_) => Phase::Incoming,
            Self::Responding(_) | Self::Response(_) | Self::Closing(_) => Phase::Responding,
            Self::Duplex(_) => Phase::Duplex,
            Self::Active(_)
            | Self::Streaming(_)
            | Self::Initial(..)
            | Self::Chunk(..)
            | Self::Finishing => Phase::Active,
            Self::Stopped => Phase::Stopped,
        }
    }
}

pub(in crate::manifold) struct Slot<'d, A: Application<'d, ID>, M: release::Mode, const ID: u8> {
    identity: requests::Identity,
    finished: bool,
    method: Method,
    queue: Queue,
    pub(in crate::manifold) entry:
        Entry<A::Incoming, Code, State<'d, A::Duplex>, A::Task, Pending<'d, M>, Plan<Chunk<'d>>>,
    ready: links::Hook,
}

impl<'d, A: Application<'d, ID>, M: release::Mode, const ID: u8> Slot<'d, A, M, ID> {
    fn new(
        identity: requests::Identity,
        index: links::Index,
        entry: Entry<
            A::Incoming,
            Code,
            State<'d, A::Duplex>,
            A::Task,
            Pending<'d, M>,
            Plan<Chunk<'d>>,
        >,
    ) -> Self {
        Self {
            identity,
            finished: false,
            method: Method::Other,
            queue: Queue::Idle,
            entry,
            ready: Hook::new(index),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::manifold) enum Queue {
    Idle,
    Ready,
    Blocked,
}

const _: () = assert!(size_of::<Queue>() == 1);

#[repr(C)]
struct Payload<T, U = ()> {
    tag: u8,
    value: T,
    other: U,
}

pub(in crate::manifold) struct Entries<'d, A: Application<'d, ID>, M: release::Mode, const ID: u8> {
    slots: runtime::Map<Slot<'d, A, M, ID>, Tag>,
    ready: links::raw::Chain,
    blocked: links::raw::Chain,
}

impl<'d, A: Application<'d, ID>, M: release::Mode, const ID: u8> Entries<'d, A, M, ID> {
    fn try_new(plan: hash::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: Map::try_new(plan)?,
            ready: links::raw::Chain::new(),
            blocked: links::raw::Chain::new(),
        })
    }

    pub(in crate::manifold) fn insert(
        &mut self,
        owner: requests::Identity,
        entry: Entry<
            A::Incoming,
            Code,
            State<'d, A::Duplex>,
            A::Task,
            Pending<'d, M>,
            Plan<Chunk<'d>>,
        >,
    ) -> Result<requests::Id, errors::Create<Tag>> {
        use requests::Id;
        let stream = owner.stream_id();
        let vacant = self
            .slots
            .try_vacant(stream.number(), |slot| slot.identity.stream_id() == stream)?;
        let value = Slot::new(owner, vacant.index(), entry);
        let key = vacant.insert(value).key();
        Ok(Id::from_entry(owner, key))
    }

    pub(in crate::manifold) fn reserve(
        &mut self,
        owner: requests::Identity,
    ) -> Result<Reserved<'_, 'd, A, M, ID>, errors::Create<Tag>> {
        let stream = owner.stream_id();
        let vacant = self
            .slots
            .try_vacant(stream.number(), |slot| slot.identity.stream_id() == stream)?;
        let value = Slot::new(owner, vacant.index(), Entry::Reserved);
        let entry = vacant.insert(value);
        Ok(Reserved {
            entry: Occupied {
                entry,
                ready: &mut self.ready,
                blocked: &mut self.blocked,
            },
        })
    }

    pub(in crate::manifold) fn resolve(
        &mut self,
        owner: Option<requests::Identity>,
        index: Option<u32>,
        finished: bool,
    ) -> Option<Occupied<'_, 'd, A, M, ID>> {
        let (owner, index) = (owner?, index?);
        let mut entry = self.slots.entry_at(index as usize)?;
        if entry.get().identity != owner {
            return None;
        }
        if finished {
            entry.get_mut().finished = true;
        }
        Some(Occupied {
            entry,
            ready: &mut self.ready,
            blocked: &mut self.blocked,
        })
    }

    pub(in crate::manifold) fn contains(&self, id: requests::Id) -> bool {
        matches!(self.slots.get(id.entry()), Some(slot) if slot.identity == id.identity())
    }

    pub(in crate::manifold) fn phase(&self, owner: requests::Identity, index: u32) -> Phase {
        self.slots
            .key_value_at(index as usize)
            .filter(|(_, slot)| slot.identity == owner)
            .map_or(Phase::Missing, |(_, slot)| slot.entry.phase())
    }

    pub(in crate::manifold) fn reserved(&self) -> impl Iterator<Item = requests::Identity> + '_ {
        self.slots
            .values()
            .filter_map(|slot| matches!(&slot.entry, Entry::Reserved).then_some(slot.identity))
    }

    pub(in crate::manifold) fn try_id(
        &self,
        key: key::Handle<runtime::Domain<Tag>>,
    ) -> Option<requests::Id> {
        use requests::Id;
        let slot = self.slots.get(key)?;
        Some(Id::from_entry(slot.identity, key))
    }

    pub(in crate::manifold) fn entry(
        &mut self,
        id: requests::Id,
    ) -> Result<Occupied<'_, 'd, A, M, ID>, Error> {
        let entry = self.slots.entry(id.entry()).map_err(Error::Lookup)?;
        if entry.get().identity != id.identity() {
            return Err(Error::Identity);
        }
        Ok(Occupied {
            entry,
            ready: &mut self.ready,
            blocked: &mut self.blocked,
        })
    }

    fn front<const WAIT: bool>(&mut self) -> Option<Occupied<'_, 'd, A, M, ID>> {
        let index = if WAIT {
            self.blocked.first()
        } else {
            self.ready.first()
        }?;
        let live = unsafe {
            depot::raw::Proof::new((
                (&mut self.slots, (&mut self.ready, &mut self.blocked)),
                index,
            ))
        };
        let (entry, (ready, blocked)) = Map::bind(live);
        Some(Occupied {
            entry,
            ready,
            blocked,
        })
    }

    pub(in crate::manifold) fn resume(&mut self) {
        if let Some(mut entry) = self.front::<true>() {
            entry.queue::<false, false>();
        }
    }

    pub(in crate::manifold) fn is_empty<const WAIT: bool>(&self) -> bool {
        if WAIT {
            self.blocked.is_empty()
        } else {
            self.ready.is_empty()
        }
    }

    /// Removes every resident entry through its canonical queue membership,
    /// reporting the roots that survived the exhaustive sweep.
    fn drain<C: Copy, O, G: credit::Origin>(
        mut self,
        ledger: &mut credit::raw::Ledger<'_, G>,
        mut app: Pin<&mut A>,
        life: &mut O,
        handle: C,
    ) -> Residual
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        use requests::Id;
        for index in 0..self.slots.capacity() {
            let Some(slot) = self.slots.entry_at(index) else {
                continue;
            };
            let key = slot.key();
            let mut occupied = Occupied {
                entry: slot,
                ready: &mut self.ready,
                blocked: &mut self.blocked,
            };
            occupied.idle();
            let mut slot = occupied.entry;
            let id = Id::from_entry(slot.get().identity, key);
            let flow = {
                use life::exchange::Id;
                Id::new(handle, id.stream_id())
            };
            let place = ptr::from_mut(&mut slot.get_mut().entry);
            let release = match unsafe { &mut *place } {
                Entry::Stopped => {
                    slot.discard();
                    continue;
                }
                Entry::Reserved | Entry::Responding(_) => None,
                Entry::Incoming(input) => {
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { stop(place) };
                    <A::Incoming>::release(unsafe { loan.into_slot() })
                }
                Entry::Duplex(state) => {
                    drop(unsafe { take_slot(place, state) });
                    None
                }
                Entry::Active(task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                    life.observe(Event::TaskCancelled(flow));
                    None
                }
                Entry::Streaming(task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                    None
                }
                Entry::Initial(response, task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    let response = unsafe { take_slot(place, response) };
                    A::cancel(app.as_mut(), task);
                    drop(response);
                    None
                }
                Entry::Chunk(chunk, task) => {
                    let task = unsafe { ptr::from_mut(task).read() };
                    let chunk = unsafe { take_slot(place, chunk) };
                    A::cancel(app.as_mut(), task);
                    drop(chunk);
                    None
                }
                Entry::Finishing => None,
                Entry::Response(response) | Entry::Closing(response) => {
                    drop(unsafe { take_slot(place, response) });
                    None
                }
            };
            if let Some(release) = release
                && let Discard::Rejected { release, error } =
                    release.try_discard(ledger, life.body(flow))
            {
                life.diagnostic(&error);
                release.discard(life.body(flow));
            }
            slot.discard();
            flow.retire(life, Outcome::Cancelled);
        }
        Residual {
            entries: self.slots.len(),
            ready: usize::from(!self.ready.is_empty() || !self.blocked.is_empty()),
        }
    }
}

/// Exact roots that survived one exhaustive drain of the resident table.
struct Residual {
    entries: usize,
    ready: usize,
}

pub struct Occupied<'a, 'd, A: Application<'d, ID>, M: release::Mode, const ID: u8> {
    pub(in crate::manifold) entry: entry::Live<'a, Slot<'d, A, M, ID>, Tag, entry::Occupied>,
    ready: &'a mut links::raw::Chain,
    blocked: &'a mut links::raw::Chain,
}

impl<'a, 'd, A: Application<'d, ID>, M: release::Mode, const ID: u8> Occupied<'a, 'd, A, M, ID> {
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        use requests::Id;
        Id::from_entry(self.entry.get().identity, self.entry.key())
    }

    fn idle(&mut self) {
        let index = self.entry.slot_index();
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((&self.entry, index))
        };
        let slot = Live::project_raw(live);
        match unsafe { ptr::addr_of!((*slot).queue).read() } {
            Queue::Ready => {
                unsafe { depot::raw::Hooks::chain_unlink(&*self, self.ready, index) }.idle();
            }
            Queue::Blocked => {
                unsafe { depot::raw::Hooks::chain_unlink(&*self, self.blocked, index) }.idle();
            }
            Queue::Idle => return,
        }
        unsafe { ptr::addr_of_mut!((*slot).queue).write(Queue::Idle) };
    }

    fn queue<const WAIT: bool, const ROTATE: bool>(&mut self) {
        let next = if WAIT { Queue::Blocked } else { Queue::Ready };
        let index = self.entry.slot_index();
        let target = if WAIT { &*self.blocked } else { &*self.ready };
        let current = self.entry.get().queue;
        if current == next {
            if ROTATE {
                unsafe { target.rotate(&*self, index, &self.entry.get().ready, false) };
            }
            return;
        }
        unsafe {
            match current {
                Queue::Ready => {
                    let detached = depot::raw::Hooks::chain_unlink(&*self, self.ready, index);
                    depot::raw::Hooks::push(&*self, detached, target);
                }
                Queue::Blocked => {
                    let detached = depot::raw::Hooks::chain_unlink(&*self, self.blocked, index);
                    depot::raw::Hooks::push(&*self, detached, target);
                }
                Queue::Idle => depot::raw::Hooks::chain_push(&*self, target, index),
            }
        }
        self.entry.get_mut().queue = next;
    }

    fn wake_if_idle(mut self) {
        if self.entry.get().queue == Queue::Idle {
            self.queue::<false, false>();
        }
    }

    fn remove(mut self) {
        self.idle();
        self.entry.discard();
    }

    fn stop(mut self) {
        if self.entry.get().finished {
            self.remove();
        } else {
            self.idle();
        }
    }

    pub fn reserve(&mut self) {
        self.idle();
        self.entry.get_mut().entry = Entry::Reserved;
    }

    /// # Safety
    /// Tag and every pending owner name this selected root's same response payload.
    unsafe fn send_reply<'pending, L, E, B>(
        mut self,
        tag: *mut u8,
        id: requests::Id,
        owner: slot::Occupied<'pending, Pending<'d, M>>,
        closing: bool,
        native: &mut head::Head<'_, '_, 'd, A, L, E, B, ID>,
    ) -> ControlFlow<()>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        E: state::State<'d>,
        B: Recv,
    {
        let outcome = match native.send(owner, id) {
            Ok(ControlFlow::Break(owner)) => {
                drop(owner.into_uninit());
                unsafe {
                    tag.cast::<Entry>().write(if closing {
                        Entry::Closing(())
                    } else {
                        Entry::Response(())
                    });
                }
                self.queue::<true, false>();
                return if native.conn.view().is_closing() {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                };
            }
            Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
            Ok(ControlFlow::Continue(response::State::Streaming)) => Err(ErrorCode::Internal),
            Err(code) => Err(code),
        };
        self.finish(native, id, closing, outcome, None)
    }

    /// # Safety
    /// Root retains the final pending field and its stopped tag; entry owns the initialized Body.
    pub(in crate::manifold) unsafe fn stream<'plane, T, S, L, D, B, const N: usize>(
        mut self,
        root: *mut Entry<
            A::Incoming,
            Code,
            State<'d, A::Duplex>,
            A::Task,
            Pending<'d, M>,
            Plan<Chunk<'d>>,
        >,
        id: requests::Id,
        owner: slot::Occupied<'_, Pending<'d, M>>,
        task: A::Task,
        mut entry: schedule::raw::Record<
            'plane,
            'd,
            A::Queued,
            server::Handle<'d, ID>,
            schedule::raw::Attached<'plane, 'd, server::Handle<'d, ID>>,
            T,
        >,
        quota: [&mut u32; N],
        native: &mut head::Head<'_, '_, 'd, A, L, D, B, ID>,
    ) -> ControlFlow<()>
    where
        T: schedule::raw::Variant<A::Queued, Value = task::Body<T, S>>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let outcome = match native.send(owner, id) {
            Ok(ControlFlow::Break(owner)) => {
                drop(owner.into_uninit());
                unsafe {
                    ptr::addr_of_mut!((*root.cast::<Payload<Pending<'d, M>, A::Task>>()).other)
                        .write(task);
                    root.cast::<Entry>().write(Entry::Initial((), ()));
                }
                drop(entry);
                self.queue::<true, false>();
                return if native.conn.view().is_closing() {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                };
            }
            Ok(ControlFlow::Continue(response::State::Streaming)) => {
                entry.value().clear_held();
                unsafe { root.write(Entry::Streaming(task)) };
                entry.wake();
                self.idle();
                return if native.conn.view().is_closing() {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                };
            }
            Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
            Err(code) => Err(code),
        };
        task::Storage::discard(entry, quota);
        drop(task);
        self.finish(native, id, false, outcome, None)
    }

    pub(in crate::manifold) fn end_stream<'scope, L, D, B>(
        mut self,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        result: Result<(), ErrorCode>,
    ) -> ControlFlow<()>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Retain<'d>,
    {
        use life::exchange::Id;
        use sark_core::life::owners::Projection;
        let id = self.id();
        let place = ptr::from_mut(&mut self.entry.get_mut().entry);
        let task = match unsafe { &mut *place } {
            Entry::Streaming(task) => unsafe { ptr::from_mut(task).read() },
            _ => return ControlFlow::Break(()),
        };
        unsafe { stop(place) };
        drop(task);
        let cancel =
            native
                .h3
                .ingress()
                .cancelled(native.conn, id.stream_id(), native.life, native.handle);
        if !matches!(cancel, Ok(false)) {
            return self.finish(native, id, false, Ok(Outcome::Cancelled), cancel.err());
        }
        let outcome = match result {
            Err(code) => Err(code),
            Ok(()) => match native.h3.h3_mut().reply().finish(id.target()) {
                Ok(charge) => {
                    Projection::new(native.life).apply(Effect::new(
                        Id::new(native.handle, id.stream_id()),
                        charge,
                        Change::StagingAcquired(Acquire::StreamChunk),
                    ));
                    Ok(Outcome::Completed)
                }
                Err(error) if native.h3.h3().queues.is_pressure(&error) => {
                    unsafe { place.write(Entry::Finishing) };
                    self.queue::<true, false>();
                    return if native.conn.view().is_closing() {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    };
                }
                Err(error) => Err(failure::response(native.life, native.handle, id, error)),
            },
        };
        self.finish(native, id, false, outcome, None)
    }

    fn publish<const CLOSING: bool, L, D, B>(
        mut self,
        reply: slot::Occupied<'_, Pending<'d, M>>,
        native: &mut head::Head<'_, '_, 'd, A, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.id();
        let place = ptr::from_mut(&mut self.entry.get_mut().entry);
        let target = unsafe { vacant(place.cast::<u8>()) };
        let owner = target.insert(reply.into_inner());
        let cancel =
            native
                .h3
                .ingress()
                .cancelled(native.conn, id.stream_id(), native.life, native.handle);
        if !matches!(cancel, Ok(false)) {
            Pending::discard(owner, native.h3.h3_mut(), id);
            let _ = self.finish(native, id, CLOSING, Ok(Outcome::Cancelled), cancel.err());
            return;
        }
        unsafe {
            let _ = self.send_reply(place.cast(), id, owner, CLOSING, native);
        }
    }

    pub fn status<'scope, L, D, B>(
        self,
        code: Code,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.id();
        let mut selected = self;
        selected.entry.get_mut().entry = Entry::Responding(code);
        selected.queue::<false, false>();
        if let Err(error) =
            D::transition(native.deadline, id, Transition::ResponseReady, native.now)
        {
            native.close(error.code());
        }
    }

    pub fn guarded<'scope, L, D, B>(
        mut self,
        reply: slot::Occupied<'_, Pending<'d, M>>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.id();
        if let Err(code) = native.ready(id) {
            native.h3.h3_mut().reply().discard(id.target());
            drop(reply);
            self.reserve();
            return native.close(code);
        }
        self.publish::<true, L, D, B>(reply, native);
    }

    pub fn reject_input<'scope, L, D, B>(
        mut self,
        code: ErrorCode,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.id();
        let Some(resident) = native.reject_input(id, code) else {
            return;
        };
        let proof = native
            .life
            .body(exchange::Id::new(native.handle, id.stream_id()));
        self.entry.get_mut().entry = Entry::Stopped;
        self.remove();
        drop(proof);
        native.rejected(id, resident, code);
    }

    pub fn reject<'scope, L, D, B>(
        self,
        error: task::Error<A::Admission>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let id = self.id();
        let retained = !self.entry.get().finished;
        self.stop();
        use crate::manifold::owners::Projection;
        use sark_core::route::Reject;

        let code = match A::rejection(&error) {
            Reject::Unavailable | Reject::PayloadTooLarge => ErrorCode::ExcessiveLoad,
            Reject::BadRequest => ErrorCode::Message,
            Reject::Internal => ErrorCode::Internal,
        };
        Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
        native.retired(id, retained);
    }

    pub(in crate::manifold) fn finish<'scope, L, D, B>(
        mut self,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        id: requests::Id,
        closing: bool,
        outcome: Result<Outcome, ErrorCode>,
        cancel: Option<ErrorCode>,
    ) -> ControlFlow<()>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        let finished = self.entry.get().finished;
        let removed = if closing || finished {
            self.remove();
            Some(finished)
        } else {
            self.idle();
            None
        };
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(code) => {
                if let Err(error) =
                    session::discard_response(native.h3, native.life, native.handle, id.stream_id())
                {
                    manifold::close_connection_scoped(native.conn, error.code::<false>());
                }
                Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
                Outcome::Rejected
            }
        };
        let retired = match removed {
            Some(finished) => finish::removed(
                native.h3,
                native.deadline,
                native.now,
                native.conn,
                id,
                !finished,
            ),
            None => finish::retained(native.deadline, id, native.now),
        };
        Id::new(native.handle, id.stream_id()).retire(native.life, outcome);
        if let Err(error) = retired {
            manifold::close_connection_scoped(native.conn, error.code());
        }
        if let Some(code) = cancel {
            if let Err(discard) =
                session::discard_response(native.h3, native.life, native.handle, id.stream_id())
            {
                manifold::close_connection_scoped(native.conn, discard.code::<false>());
            }
            manifold::close_connection_scoped(native.conn, code);
            return ControlFlow::Break(());
        }
        if native.conn.view().is_closing() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

unsafe impl<'d, A: Application<'d, ID>, M: release::Mode, const ID: u8> depot::raw::Hooks
    for Occupied<'_, 'd, A, M, ID>
{
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((&self.entry, index))
        };
        let slot = Live::project_raw(live);
        unsafe { &*ptr::addr_of!((*slot).ready) }
    }
}

pub struct Input<'a, 'd, A: Application<'d, ID>, M: release::Mode, O: credit::Origin, const ID: u8>
{
    live: Occupied<'a, 'd, A, M, ID>,
    slot: *mut Slot<'d, A, M, ID>,
    origin: PhantomData<fn(O) -> O>,
}

impl<'a, 'd, A: Application<'d, ID>, M: release::Mode, O: credit::Origin, const ID: u8>
    Input<'a, 'd, A, M, O, ID>
{
    pub fn id(&self) -> requests::Id {
        use requests::Id;
        let identity = unsafe { ptr::addr_of!((*self.slot).identity).read() };
        Id::from_entry(identity, self.live.entry.key())
    }

    pub fn method(&self) -> Method {
        unsafe { ptr::addr_of!((*self.slot).method).read() }
    }

    pub fn wait<const ROTATE: bool>(
        mut self,
        input: credit::raw::Loan<slot::Occupied<'_, A::Incoming>, O>,
        work: InputWork,
    ) -> Option<requests::Id> {
        let id = self.id();
        drop(input.into_uninit());
        unsafe {
            ptr::addr_of_mut!((*self.slot).entry)
                .cast::<Entry>()
                .write(Entry::Incoming(()))
        };
        match work {
            InputWork::NeedInput => {
                if ROTATE {
                    self.live.idle();
                }
                Some(id)
            }
            InputWork::PollRequired => {
                self.live.queue::<false, ROTATE>();
                None
            }
        }
    }

    pub fn vacant(
        self,
        input: credit::raw::Loan<slot::raw::Vacant<'a, A::Incoming>, O>,
    ) -> Occupied<'a, 'd, A, M, ID> {
        drop(input);
        self.live
    }

    pub fn open_duplex<'scope, 'env, R, S, Q, L, D, B, const FAMILY: usize>(
        self,
        vacant: credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        length: Option<usize>,
        boundary: Boundary,
        app: &'env S,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        segments: &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    ) where
        'd: 'env,
        R: duplex::Route<'env, S, Request = Q>,
        R::Session: Session<'d>,
        Q: Schema
            + for<'value, 'frame> Project<
                'd,
                &'value mut <<Q as Schema>::Body as flow::raw::Buffer<'d>>::Ready<'frame>,
                Infallible,
            >,
        Q::Body: flow::raw::Buffer<'d>,
        A: Construct<R::Session, FAMILY, Output = A::Duplex>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use segments::Error::Retain;
        if matches!(length, Some(1..)) {
            drop(head);
            return self
                .vacant(vacant.into_vacant())
                .status(Code::BAD_REQUEST, native);
        }
        let session = {
            let view = <Q::Head as request::Projection<Q>>::borrow(&head);
            let origin = [];
            let mut input: <Q::Body as flow::raw::Buffer<'d>>::Ready<'_> =
                <Q::Body as flow::raw::Buffer<'d>>::empty_at(&origin);
            match <Q as Project<
                'd,
                &mut <Q::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                Infallible,
            >>::try_view::<&[u8]>(&view, &mut input)
            {
                Ok(view) => Ok(R::open::<
                    &[u8],
                    &mut <Q::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                    Infallible,
                >(view, app)),
                Err(error) => Err(<Q as Project<
                    'd,
                    &mut <Q::Body as flow::raw::Buffer<'d>>::Ready<'_>,
                    Infallible,
                >>::reject(error)),
            }
        };
        drop(head);
        match session {
            Ok(session) => {
                let session = <A as Construct<R::Session, FAMILY>>::construct(session);
                let buffer = match segments.try_hold() {
                    Ok(buffer) => buffer,
                    Err(error) => {
                        drop(session);
                        let mut selected = self.vacant(vacant.into_vacant());
                        selected.reserve();
                        let error = Error::Segments(Retain(error));
                        native.life.diagnostic(&error);
                        return selected.reject_input(error.code(), native);
                    }
                };
                let mut state = {
                    use input::State;
                    State::open(session, Buf::new(buffer))
                };
                let finished = match boundary {
                    Boundary::More => Ok(()),
                    Boundary::End => state.finish(),
                };
                let mut selected = self.vacant(vacant.into_vacant());
                selected.entry.get_mut().entry = Entry::Duplex(State {
                    input: state,
                    response: Response::Pending,
                });
                selected.queue::<false, false>();
                match finished {
                    Ok(()) => {}
                    Err(error) => {
                        let error = Error::Duplex(error);
                        native.life.diagnostic(&error);
                        selected.reject_input(error.code(), native);
                    }
                }
            }
            Err(error) => self
                .vacant(vacant.into_vacant())
                .status(error.status(), native),
        }
    }

    /// # Safety
    /// Both tags name the admitted full products in this incoming root.
    pub unsafe fn open_buffer<'scope, const STREAM: bool, R, S, Q, T: Copy, L, D, B>(
        self,
        mut input: credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
        start: Start,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        [open, ready]: [T; 2],
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let pointer = input.as_mut_ptr().cast::<A::Incoming>();
        match unsafe {
            incoming::raw::Buffered::<
                T,
                <Q::Head as request::Projection<Q>>::Data<Bytes>,
                flow::raw::Receiver<'d, Q::Body, (), Infallible>,
            >::start(input, start)
        } {
            ControlFlow::Continue(body) => {
                let place = pointer
                    .cast::<incoming::raw::Buffered<
                        T,
                        <Q::Head as request::Projection<Q>>::Data<Bytes>,
                        flow::raw::Receiver<'d, Q::Body, (), Infallible>,
                    >>()
                    .as_ptr();
                // SAFETY: the body is initialized and these fields are disjoint in the admitted root.
                unsafe {
                    ptr::addr_of_mut!((*place).head).write(head);
                    ptr::addr_of_mut!((*place).tag).write(open);
                }
                let input = unsafe { body.project(pointer) };
                let _ = self.wait::<true>(input, InputWork::NeedInput);
            }
            ControlFlow::Break(body) => {
                if STREAM {
                    let place = pointer
                        .cast::<incoming::raw::Buffered<
                            T,
                            <Q::Head as request::Projection<Q>>::Data<Bytes>,
                            flow::raw::Receiver<'d, Q::Body, (), Infallible, admit::Buffered>,
                        >>()
                        .as_ptr();
                    // SAFETY: the complete Buffered layout was admitted before initialization.
                    unsafe {
                        ptr::addr_of_mut!((*place).head).write(head);
                        ptr::addr_of_mut!((*place).tag).write(ready);
                    }
                    let input = unsafe { body.project(pointer) };
                    let _ = self.wait::<true>(input, InputWork::PollRequired);
                } else {
                    unsafe {
                        self.respond::<true, R, S, Q, L, D, B>(body, head, app, ledger, native)
                    }
                }
            }
        }
    }

    /// # Safety
    /// The selected fields and tags belong to this exact generated task receiver.
    pub unsafe fn push_task<'scope, C: flow::raw::Codec<'d> + 'a, T: Copy, H, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        tag: T,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), Infallible>>,
        bytes: usize,
        boundary: Boundary,
        request: credit::Limits,
        total: credit::Limits,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use flow::PushError;
        let pointer = input.as_mut_ptr().cast::<incoming::raw::Buffered<
            T,
            H,
            flow::raw::Receiver<'d, C, (), Infallible>,
            Id<'d>,
        >>();
        let result = {
            let mut event = native.life.body({
                use life::exchange::Id;
                Id::new(native.handle, self.id().stream_id())
            });
            let root = native.h3.h3.ingress.segments.get();
            unsafe {
                flow::raw::Receiver::join(
                    &mut incoming::raw::Buffered::body(input.reborrow().project(pointer)),
                    ledger,
                    &mut event,
                    source,
                    root,
                    request,
                    total,
                )
            }
        };
        match result {
            Ok(()) => {
                let input = match boundary {
                    Boundary::More => input,
                    Boundary::End => {
                        let mut input = input.into_uninit();
                        if let Err(error) = unsafe {
                            incoming::raw::Buffered::<
                                T,
                                H,
                                flow::raw::Receiver<'d, C, (), Infallible>,
                                Id<'d>,
                            >::close(&mut input, tag)
                        } {
                            let input = unsafe { input.assume_init() };
                            let code = ErrorCode::from(&error);
                            self.push_error(input, ledger, native, error, code);
                            return;
                        }
                        unsafe { input.assume_init() }
                    }
                };
                let id = self.id();
                let _ = self.wait::<false>(input, InputWork::PollRequired);
                if let Err(error) = native
                    .h3
                    .ingress()
                    .release(native.conn, id.stream_id(), bytes)
                {
                    return native.close(error.code());
                }
                if let Err(code) = native.progress(id, bytes, boundary) {
                    return native.close(code);
                }
                if boundary == Boundary::End {
                    native.life.observe(Event::InputFinished(exchange::Id::new(
                        native.handle,
                        id.stream_id(),
                    )));
                }
            }
            Err(PushError::Body(error)) => {
                let code = ErrorCode::from(&error);
                self.push_error(input, ledger, native, error, code);
            }
            Err(PushError::Codec(error)) => {
                let code = ErrorCode::from(C::reject_join(error.error()));
                self.push_error(input, ledger, native, error, code);
            }
        }
    }

    /// # Safety
    /// Body and tag select this route's complete admitted buffered product.
    pub unsafe fn push_buffer<'scope, const STREAM: bool, R, S, Q, T: Copy, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        body: NonNull<flow::raw::Receiver<'d, Q::Body, (), Infallible>>,
        ready: T,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        source: Option<segments::raw::Data<'d, (), Infallible>>,
        bytes: usize,
        boundary: Boundary,
        request: credit::Limits,
        total: credit::Limits,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Retain<'d>,
    {
        use flow::PushError;
        use life::exchange::Id;
        let id = self.id();
        let result = {
            let mut event = native.life.body(Id::new(native.handle, id.stream_id()));
            let root = native.h3.h3.ingress.segments.get();
            unsafe {
                flow::raw::Receiver::join(
                    &mut input.reborrow().project(body),
                    ledger,
                    &mut event,
                    source,
                    root,
                    request,
                    total,
                )
            }
        };
        match result {
            Ok(()) => {}
            Err(PushError::Body(error)) => {
                let code = ErrorCode::from(&error);
                return self.push_error(input, ledger, native, error, code);
            }
            Err(PushError::Codec(error)) => {
                let code = ErrorCode::from(<Q::Body as flow::raw::Buffer<'d>>::reject_join(
                    error.error(),
                ));
                return self.push_error(input, ledger, native, error, code);
            }
        }
        if let Err(error) = native
            .h3
            .ingress()
            .consumed(native.conn, id.stream_id(), bytes)
        {
            let _ = self.wait::<false>(input, InputWork::NeedInput);
            return native.close(error.code());
        }
        if let Err(code) = native.progress(id, bytes, boundary) {
            let _ = self.wait::<false>(input, InputWork::NeedInput);
            return native.close(code);
        }
        if boundary == Boundary::More {
            let _ = self.wait::<false>(input, InputWork::NeedInput);
            return;
        }
        native
            .life
            .observe(Event::InputFinished(Id::new(native.handle, id.stream_id())));
        unsafe {
            self.finish_body::<STREAM, R, S, Q, T, L, D, B>(input, ready, app, ledger, native);
        }
    }

    /// # Safety
    /// The initialized incoming product has this route's admitted buffered layout.
    pub unsafe fn finish_body<'scope, const STREAM: bool, R, S, Q, T: Copy, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ready: T,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let mut input = input.into_uninit();
        if let Err(error) = unsafe {
            incoming::raw::Buffered::<
                T,
                <Q::Head as request::Projection<Q>>::Data<Bytes>,
                flow::raw::Receiver<'d, Q::Body, (), Infallible>,
            >::buffer(&mut input)
        } {
            return self.end_error(unsafe { input.assume_init() }, ledger, native, error);
        }
        let pointer = input.as_mut_ptr().cast::<incoming::raw::Buffered<
            T,
            <Q::Head as request::Projection<Q>>::Data<Bytes>,
            flow::raw::Receiver<'d, Q::Body, (), Infallible, admit::Buffered>,
        >>();
        if STREAM {
            unsafe { ptr::addr_of_mut!((*pointer.as_ptr()).tag).write(ready) };
            let input = unsafe { input.assume_init() };
            let _ = self.wait::<true>(input, InputWork::PollRequired);
        } else {
            let input = unsafe { input.project(pointer) };
            let (head, body) = incoming::raw::Buffered::take(input);
            unsafe {
                self.respond::<false, R, S, Q, L, D, B>(body, head, app, ledger, native);
            }
        }
    }

    /// # Safety
    /// The product is this root's initialized Ready variant and uses the supplied task scope.
    pub unsafe fn stream<'scope, 'brand, 'tasks, R, S, Q, T: Copy, Case, L, D, B, const N: usize>(
        self,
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
                &'tasks mut schedule::Pool<
                    'd,
                    A::Queued,
                    KeyTag<ID>,
                    server::Handle<'d, ID>,
                    server::Handle<'d, ID>,
                >,
            >,
        >,
        quota: [&'tasks mut u32; N],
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
        A: Application<'d, ID, Task = fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>>,
        Case: schedule::raw::Variant<A::Queued, Value = task::Body<Case, R::Stream<'d>>>,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        use server::Handle;
        use server::task::Streams;
        use task::Error::Admission;
        let storage = Streams {
            scope,
            quota,
            target: Handle::from_request(native.handle, self.id()),
            parent,
            tag,
        };
        let (head, body) = incoming::raw::Buffered::take(input);
        let body = {
            let mut evidence = native.evidence(&self);
            body.admit(ledger, &mut evidence)
        };
        let mut output = MaybeUninit::uninit();
        let response = native.dispatch::<R, S, Q, _>(
            self.id(),
            self.method(),
            body,
            head,
            app,
            storage,
            slot::raw::Vacant::new(&mut output),
        );
        let pointer = unsafe {
            ptr::addr_of_mut!((*self.slot).entry).cast::<Payload<MaybeUninit<A::Incoming>>>()
        };
        let vacant =
            unsafe { ledger.bind_mut(&mut *ptr::addr_of_mut!((*pointer).value)) }.into_vacant();
        let error = match response {
            Ok((reply, stored)) => {
                match stored.map_err(|error| ErrorCode::from(Admission(error).rejection())) {
                    Ok(Some((task, entry, quota))) => {
                        let id = self.id();
                        let flow = Id::new(native.handle, id.stream_id());
                        native.life.observe(Event::TaskAdmitted(flow));
                        native.life.observe(Event::TaskPollReady(flow));
                        drop(vacant);
                        let place = unsafe { ptr::addr_of_mut!((*self.slot).entry) };
                        let target = unsafe { self::vacant(place.cast::<u8>()) };
                        let owner = target.insert(reply.into_inner());
                        let cancel = native.h3.ingress().cancelled(
                            native.conn,
                            id.stream_id(),
                            native.life,
                            native.handle,
                        );
                        if !matches!(cancel, Ok(false)) {
                            let _ = task::Storage::discard(entry, quota);
                            drop(task);
                            Pending::discard(owner, native.h3.h3_mut(), id);
                            let _ = self.live.finish(
                                native,
                                id,
                                false,
                                Ok(Outcome::Cancelled),
                                cancel.err(),
                            );
                            return ControlFlow::Break(());
                        }
                        unsafe {
                            let _ = self
                                .live
                                .stream(place, id, owner, task, entry, quota, native);
                        }
                        return ControlFlow::Break(());
                    }
                    Ok(None) => {
                        self.vacant(vacant).publish::<false, L, D, B>(reply, native);
                        return ControlFlow::Break(());
                    }
                    Err(code) => {
                        native.h3.h3_mut().reply().discard(self.id().target());
                        drop(reply);
                        Ok(code)
                    }
                }
            }
            Err(error) => error,
        };
        let selected = self.vacant(vacant);
        let id = selected.id();
        selected.remove();
        let code = native.error(id, error);
        Projection::new(native.life, native.handle).reset(native.conn, id.target(), code);
        native.retired(id, false);
        ControlFlow::Break(())
    }

    /// # Safety
    /// Body is the initialized buffered field of this root, and head belongs to the same request.
    pub unsafe fn respond<'scope, const INITIAL: bool, R, S, Q, L, D, B>(
        self,
        body: credit::raw::Loan<
            slot::Occupied<'_, flow::raw::Receiver<'d, Q::Body, (), Infallible, admit::Buffered>>,
            O,
        >,
        head: <Q::Head as request::Projection<Q>>::Data<Bytes>,
        app: &S,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
    ) where
        R: Route<S, Request = Q>
            + for<'value> Invoke<
                'd,
                S,
                &'value mut <Q::Body as flow::raw::Codec<'d>>::Output<(), Infallible>,
                Infallible,
            >,
        Q: Schema,
        Q::Body: flow::raw::Buffer<'d>,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let body = {
            let mut evidence = native.evidence(&self);
            body.admit(ledger, &mut evidence)
        };
        let mut output = MaybeUninit::uninit();
        let response = native.dispatch::<R, S, Q, ()>(
            self.id(),
            self.method(),
            body,
            head,
            app,
            (),
            slot::raw::Vacant::new(&mut output),
        );
        let pointer = unsafe {
            ptr::addr_of_mut!((*self.slot).entry).cast::<Payload<MaybeUninit<A::Incoming>>>()
        };
        let vacant =
            unsafe { ledger.bind_mut(&mut *ptr::addr_of_mut!((*pointer).value)) }.into_vacant();
        let mut selected = self.vacant(vacant);
        match response {
            Ok((reply, _)) => selected.publish::<false, L, D, B>(reply, native),
            Err(error) => {
                let id = selected.id();
                if INITIAL {
                    selected.reserve();
                    let code = native.error(id, error);
                    selected.reject_input(code, native);
                } else {
                    selected.remove();
                    let code = native.error(id, error);
                    Projection::new(native.life, native.handle).reset(
                        native.conn,
                        id.target(),
                        code,
                    );
                    native.retired(id, false);
                }
            }
        }
    }

    /// # Safety
    /// Body points to the selected open field inside this initialized incoming owner.
    pub unsafe fn poll_open<'scope, C: flow::raw::Codec<'d>, L, D, B>(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        body: NonNull<flow::raw::Receiver<'d, C, (), Infallible>>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        budget: NonZero<usize>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let progress = {
            let mut evidence = native.evidence(&self);
            flow::raw::Codec::poll_open(
                unsafe { input.reborrow().project(body) },
                ledger,
                &mut evidence,
                budget,
            )
        };
        match progress {
            Poll::Pending => {
                ControlFlow::Continue(self.wait::<true>(input, InputWork::PollRequired))
            }
            Poll::Ready(Ok(())) => {
                ControlFlow::Continue(self.wait::<true>(input, InputWork::NeedInput))
            }
            Poll::Ready(Err(error)) => {
                let code = ErrorCode::from(C::reject(&error));
                self.step_error(input, ledger, native, error, code);
                ControlFlow::Break(())
            }
        }
    }

    /// # Safety
    /// The body and fields select this root's initialized task variant.
    pub unsafe fn poll_task<
        'scope,
        'brand,
        'env,
        R,
        T: Copy,
        S,
        F,
        V,
        Case,
        K,
        L,
        D,
        B,
        const N: usize,
    >(
        self,
        mut input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        product: NonNull<
            incoming::raw::Buffered<
                T,
                R::Fields,
                flow::raw::Receiver<'d, R::Codec, (), Infallible, admit::Finished>,
                Id<'d>,
            >,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        budget: NonZero<usize>,
        parent: ready::Target<'d>,
        tasks: Pin<
            &mut Scope<
                'brand,
                schedule::Pool<'d, F, KeyTag<ID>, server::Handle<'d, ID>, server::Handle<'d, ID>>,
            >,
        >,
        quota: [&mut u32; N],
        case: Case,
        maker: &K,
        state: &&'env S,
        timer: &Timer<'d>,
    ) -> ControlFlow<(), Option<requests::Id>>
    where
        'd: 'env,
        R: Own<'d, (), Infallible>,
        Case: Copy + schedule::raw::Variant<F, Value = schedule::raw::Future<Case, V, Id<'d>>>,
        K: Copy + FnOnce((R::Ready, &'env S, Timer<'d>)) -> V,
        A: Application<
                'd,
                ID,
                Task = fixed::Id<'brand, 'd, KeyTag<ID>, external::Key<Epoch>>,
                Admission = queue::Error<server::Handle<'d, ID>>,
            >,
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use dope::core::driver::schedule::ready::task::owner::Owner;
        use queue::Error::Task;
        use ready::task::Error::Capacity;
        use server::Handle;
        use task::Error::Admission;
        const {
            assert!(N <= 1);
        }
        let mut evidence = native.evidence(&self);
        let part = match flow::raw::Codec::step_closed(
            incoming::raw::Buffered::body(unsafe { input.reborrow().project(product) }),
            ledger,
            &mut evidence,
            budget,
        ) {
            Poll::Pending => {
                drop(evidence);
                return ControlFlow::Continue(self.wait::<true>(input, InputWork::PollRequired));
            }
            Poll::Ready(Err(error)) => {
                drop(evidence);
                let code = ErrorCode::from(<R::Codec as flow::raw::Codec<'d>>::reject(&error));
                self.step_error(input, ledger, native, error, code);
                return ControlFlow::Break(());
            }
            Poll::Ready(Ok(part)) => part,
        };
        let mut vacant = input.into_uninit();
        let product = vacant.as_mut_ptr().cast::<incoming::raw::Buffered<
            T,
            R::Fields,
            flow::raw::Receiver<'d, R::Codec, (), Infallible, admit::Finished>,
            Id<'d>,
        >>();
        let id = unsafe { ptr::addr_of!((*product.as_ptr()).prefix).read() };
        let request = incoming::raw::Buffered::request::<R, O, _>(
            unsafe { vacant.reborrow().project(product).into_slot() },
            part,
            ledger,
            &mut evidence,
        );
        drop(evidence);
        let target = Handle::from_request(native.handle, self.id());
        let owner = Owner::from(native.handle);
        if quota.first().is_some_and(|rest| **rest == 0) {
            drop(request);
            let error = Admission(Task(Capacity {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }));
            self.vacant(vacant).reject(error, native);
            return ControlFlow::Break(());
        }
        let token = {
            let mut scope = tasks.scope();
            let permit = match scope.try_admit(owner, parent.into()) {
                Ok(permit) => permit,
                Err(error) => {
                    drop(request);
                    self.vacant(vacant).reject(Admission(error), native);
                    return ControlFlow::Break(());
                }
            };
            let (token, queued) = permit.start(case, *maker, (request, *state, *timer), id, target);
            Return::return_item(queued, ());
            for rest in quota {
                *rest -= 1;
            }
            token
        };
        let id = self.id();
        let mut selected = self.vacant(vacant);
        selected.entry.get_mut().entry = Entry::Active(token);
        selected.idle();
        {
            use sark_core::life::exchange::Id;

            native
                .life
                .observe(Event::TaskAdmitted(Id::new(native.handle, id.stream_id())));
            if let Err(error) =
                D::transition(native.deadline, id, Transition::HandlerStarted, native.now)
            {
                native.close(error.code());
            }
        }
        ControlFlow::Break(())
    }

    pub fn step_error<'scope, E: Debug, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        error: E,
        code: ErrorCode,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use body::Error;
        use life::exchange::Id;
        let id = self.id();
        let flow = Id::new(native.handle, id.stream_id());
        let released = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        let mut selected = self.live;
        selected.idle();
        let code = match released {
            Ok(()) => {
                native.life.diagnostic(&error);
                drop(error);
                code
            }
            Err(release) => {
                native.life.diagnostic(&(error, Error::Credit(release)));
                ErrorCode::Internal
            }
        };
        if let Some(resident) = native.reject_input(id, code) {
            selected.entry.discard();
            native.rejected(id, resident, code);
        }
    }

    pub fn push_error<'scope, E, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        error: E,
        code: ErrorCode,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        let id = self.id();
        drop(error);
        let Some(resident) = native.reject_input(id, code) else {
            drop(input.into_uninit());
            unsafe {
                ptr::addr_of_mut!((*self.slot).entry)
                    .cast::<Entry>()
                    .write(Entry::Incoming(()))
            };
            return;
        };
        let flow = Id::new(native.handle, id.stream_id());
        let result = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        self.live.remove();
        match result {
            Ok(()) => native.rejected(id, resident, code),
            Err(error) => native.close(Error::from(error).code()),
        }
    }

    pub fn end_error<'scope, L, D, B>(
        self,
        input: credit::raw::Loan<slot::Occupied<'a, A::Incoming>, O>,
        ledger: &mut credit::raw::Ledger<'_, O>,
        native: &mut head::Head<'_, 'scope, 'd, A, L, D, B, ID>,
        error: body::Error,
    ) where
        L: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        use life::exchange::Id;
        let id = self.id();
        let flow = Id::new(native.handle, id.stream_id());
        let released = match <A::Incoming>::release(input) {
            Some(release) => release.try_abandon(ledger, native.life.body(flow)),
            None => Ok(()),
        };
        let mut selected = self.live;
        selected.idle();
        if let Err(release) = released {
            native.life.diagnostic(&error);
            native.life.diagnostic(&release);
            native.close(ErrorCode::Internal);
            return;
        }
        let code = ErrorCode::from(&error);
        if let Some(resident) = native.reject_input(id, code) {
            selected.entry.discard();
            native.rejected(id, resident, code);
        }
    }
}

#[repr(transparent)]
pub(in crate::manifold) struct Reserved<
    'a,
    'd,
    A: Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    entry: Occupied<'a, 'd, A, M, ID>,
}

impl<'a, 'd, A: Application<'d, ID>, M: release::Mode, const ID: u8> Reserved<'a, 'd, A, M, ID> {
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        use requests::Id;
        let entry = &self.entry.entry;
        Id::from_entry(entry.get().identity, entry.key())
    }

    pub(in crate::manifold) fn discard(self) {
        self.entry.entry.discard();
    }

    pub(in crate::manifold) fn input<O: credit::Origin>(
        self,
        ledger: &credit::raw::Ledger<'_, O>,
    ) -> (
        Input<'a, 'd, A, M, O, ID>,
        credit::raw::Loan<&'a mut MaybeUninit<A::Incoming>, O>,
    ) {
        let mut live = self.entry;
        let slot = ptr::from_mut(live.entry.get_mut());
        let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
        let payload = unsafe {
            ptr::addr_of_mut!((*place.cast::<Payload<MaybeUninit<A::Incoming>>>()).value)
        };
        let input = unsafe { ledger.bind_mut(&mut *payload) };
        (
            Input {
                live,
                slot,
                origin: PhantomData,
            },
            input,
        )
    }
}

pub(in crate::manifold) struct Buf<'d> {
    root: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
    key: segments::raw::Key,
}

impl<'d> Buf<'d> {
    pub(in crate::manifold) const fn new(
        root: mem::raw::Owner<
            segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
        >,
    ) -> Self {
        Self {
            root,
            key: segments::raw::Key::EMPTY,
        }
    }

    pub(in crate::manifold) fn discard(self) -> usize {
        unsafe { self.root.get().len(&self.key) }
    }
}

impl Drop for Buf<'_> {
    fn drop(&mut self) {
        unsafe { self.key.clear(self.root.get()) };
    }
}

impl<'d> input::Buf<'d> for Buf<'d> {
    type Input = Option<segments::raw::Data<'d, (), Infallible>>;
    type Error = Error;
    type Receipt = usize;

    fn state(&self) -> Buffer {
        match self.key.is_empty() {
            true => Buffer::Empty,
            false => Buffer::Queued,
        }
    }

    fn push(&mut self, input: Self::Input) -> Result<(), Rejected<Self::Input, Self::Error>> {
        let Some(input) = input else { return Ok(()) };
        match unsafe { self.key.try_append::<1, _>(self.root.get(), input) } {
            Ok(()) => Ok(()),
            Err(rejected) => {
                let (input, error) = rejected.into_parts();
                Err(Rejected::new(Some(input), Error::Segments(error)))
            }
        }
    }

    fn take(&mut self) -> Take<'d, Self::Receipt> {
        let Some(part) = (unsafe { self.key.pop(self.root.get()) }) else {
            return Take::Empty;
        };
        let input = segments::raw::Data::from(part);
        let bytes = input.len().get();
        Take::Item {
            input,
            receipt: bytes,
        }
    }
}

pub(in crate::manifold) struct Book<'d, A: Application<'d, ID>, M: release::Mode, const ID: u8> {
    pub(in crate::manifold) entries: Entries<'d, A, M, ID>,
    pub(in crate::manifold) body_credit: credit::raw::Account,
    request: credit::Limits,
    connection: credit::Limits,
    pub(in crate::manifold) segments: mem::raw::Owner<
        segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>>,
    >,
}

impl<'d, A: Application<'d, ID>, M: release::Mode, const ID: u8> Book<'d, A, M, ID> {
    pub(in crate::manifold) fn try_new(plan: &startup::Setup) -> Result<Self, alloc::Error> {
        let cap = plan.chunks.get();
        Ok(Self {
            entries: Entries::try_new(plan.requests)?,
            body_credit: credit::raw::Account::new(),
            request: plan.request,
            connection: plan.connection,
            segments: segments::raw::Header::try_new(segments::Plan {
                segments: cap,
                chains: cap / 2,
            })?,
        })
    }

    pub(in crate::manifold) fn finish_input<'scope, O, D, B>(
        &mut self,
        owner: Option<requests::Identity>,
        index: Option<u32>,
        app: &A,
        native: &mut head::Head<'_, 'scope, 'd, A, O, D, B, ID>,
    ) where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let Some(mut live) = self.entries.resolve(owner, index, true) else {
            return failure::unbound(native.life, native.conn, owner, index);
        };
        let id = live.id();
        if let Err(error) =
            D::transition(native.deadline, id, Transition::InputFinished, native.now)
        {
            return native.close(error.code());
        }
        self.body_credit.scope(|mut ledger| {
            use life::exchange::Id;
            let flow = Id::new(native.handle, id.stream_id());
            let phase = live.entry.get().entry.phase();
            if phase != Phase::Stopped {
                native.life.observe(Event::InputFinished(flow));
            }
            let slot = ptr::from_mut(live.entry.get_mut());
            let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
            match unsafe { &mut *place } {
                Entry::Reserved | Entry::Stopped => {
                    live.remove();
                    let retired = finish::removed(
                        native.h3,
                        native.deadline,
                        native.now,
                        native.conn,
                        id,
                        false,
                    );
                    if phase == Phase::Reserved {
                        flow.retire(native.life, Outcome::Cancelled);
                    }
                    if let Err(error) = retired {
                        native.close(error.code());
                    }
                }
                Entry::Active(_)
                | Entry::Streaming(_)
                | Entry::Initial(..)
                | Entry::Chunk(..)
                | Entry::Finishing
                | Entry::Response(_)
                | Entry::Closing(_)
                | Entry::Responding(_) => {}
                Entry::Incoming(input) => {
                    let input = unsafe { ledger.bind_mut(input) };
                    unsafe { stop(place) };
                    let input = unsafe { input.into_slot() };
                    let root = Input {
                        live,
                        slot,
                        origin: PhantomData,
                    };
                    A::finish_input(app, root, input, &mut ledger, native);
                }
                Entry::Duplex(state) => match state.input.finish() {
                    Ok(()) => live.wake_if_idle(),
                    Err(error) => live.reject_input(Error::from(error).code(), native),
                },
            }
        });
    }

    pub(in crate::manifold) fn begin<'scope, O, L, D, B>(
        &mut self,
        owner: Option<requests::Identity>,
        index: Option<u32>,
        boundary: Boundary,
        head: RetainedHead<<A::Plan as section::Policy>::Block, Selected<A::Plan>, block::Plan>,
        app: &A,
        rotation: &mut L,
        native: &mut head::Head<'_, 'scope, 'd, A, O, D, B, ID>,
    ) where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        L: rotation::State<'d>,
        D: state::State<'d>,
        B: Recv,
    {
        let Some(live) = self
            .entries
            .resolve(owner, index, boundary == Boundary::End)
        else {
            return failure::unbound(native.life, native.conn, owner, index);
        };
        let id = live.id();
        let mut reserved = match live.entry.get().entry.phase() {
            Phase::Reserved => Reserved { entry: live },
            Phase::Stopped => {
                if boundary == Boundary::End {
                    if let Err(error) =
                        D::transition(native.deadline, id, Transition::InputFinished, native.now)
                    {
                        return native.close(error.code());
                    }
                    live.remove();
                    if let Err(error) = finish::removed(
                        native.h3,
                        native.deadline,
                        native.now,
                        native.conn,
                        id,
                        false,
                    ) {
                        native.close(error.code());
                    }
                }
                return;
            }
            _ => return native.close(ErrorCode::Internal),
        };
        if let Err(rotation::Admission::Draining { .. }) = rotation.admit(id.stream_id()) {
            return reserved
                .entry
                .reject_input(ErrorCode::RequestRejected, native);
        }
        reserved.entry.entry.get_mut().method = head.control().method();
        let segments = self.segments.get();
        self.body_credit.scope(|mut ledger| {
            let (root, input) = reserved.input(&ledger);
            A::h3_begin(
                app,
                head,
                root,
                input,
                &mut ledger,
                segments,
                native,
                self.request.bytes,
                boundary,
            );
        });
    }

    /// Consumes every entry and its credit and queue roots before certifying closure.
    pub(in crate::manifold) fn drain_owned<C: Copy, O>(
        self,
        app: Pin<&mut A>,
        life: &mut O,
        handle: C,
    ) -> Snapshot
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        let Self {
            entries,
            body_credit: mut credit,
            ..
        } = self;
        let residual = credit.scope(|mut ledger| entries.drain(&mut ledger, app, life, handle));
        let held = credit.retained();
        Snapshot::default().request(
            residual.entries,
            held.bytes(),
            held.chunks().into_raw() as usize,
            residual.ready,
        )
    }

    pub(in crate::manifold) fn push<'scope, O, D, B>(
        &mut self,
        owner: Option<requests::Identity>,
        index: Option<u32>,
        app: &A,
        data: Option<segments::raw::Data<'d, (), Infallible>>,
        boundary: Boundary,
        native: &mut head::Head<'_, 'scope, 'd, A, O, D, B, ID>,
    ) where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Retain<'d>,
    {
        let bytes = data.as_ref().map_or(0, |data| data.len().get());
        let Some(mut live) = self
            .entries
            .resolve(owner, index, boundary == Boundary::End)
        else {
            drop(data);
            return failure::unbound(native.life, native.conn, owner, index);
        };
        let id = live.id();
        self.body_credit.scope(|mut ledger| {
            use body::Error::InputFinished;
            let slot = ptr::from_mut(live.entry.get_mut());
            let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
            match unsafe { &mut *place } {
                Entry::Incoming(receiver) => {
                    let receiver = unsafe { ledger.bind_mut(receiver) };
                    unsafe { stop(place) };
                    let receiver = unsafe { receiver.into_slot() };
                    let root = Input {
                        live,
                        slot,
                        origin: PhantomData,
                    };
                    A::push_input(
                        app,
                        root,
                        receiver,
                        &mut ledger,
                        native,
                        data,
                        bytes,
                        boundary,
                        self.request,
                        self.connection,
                    );
                }
                Entry::Duplex(state) => {
                    if let Err(rejected) = state.input.push(data, boundary) {
                        let (input, error) = match rejected {
                            PushError::Finished(input) => (input, Error::Body(InputFinished)),
                            PushError::Buffer(rejected) => rejected.into_parts(),
                            PushError::Finish { input, error } => (input, Error::Duplex(error)),
                        };
                        drop(input);
                        return live.reject_input(error.code(), native);
                    }
                    live.wake_if_idle();
                    if let Err(code) = native.progress(id, bytes, boundary) {
                        return native.close(code);
                    }
                    if boundary == Boundary::End {
                        native.life.observe(Event::InputFinished(exchange::Id::new(
                            native.handle,
                            id.stream_id(),
                        )));
                    }
                }
                Entry::Responding(_) | Entry::Response(_) | Entry::Closing(_) => {
                    drop(data);
                    if let Err(error) =
                        native
                            .h3
                            .ingress()
                            .consumed(native.conn, id.stream_id(), bytes)
                    {
                        return native.close(error.code());
                    }
                    if let Err(code) = native.progress(id, bytes, boundary) {
                        return native.close(code);
                    }
                    if boundary == Boundary::End {
                        native.life.observe(Event::InputFinished(exchange::Id::new(
                            native.handle,
                            id.stream_id(),
                        )));
                    }
                }
                Entry::Stopped => {
                    drop(data);
                    if let Err(error) =
                        native
                            .h3
                            .ingress()
                            .consumed(native.conn, id.stream_id(), bytes)
                    {
                        return native.close(error.code());
                    }
                    if boundary == Boundary::End {
                        live.remove();
                        if let Err(error) = finish::removed(
                            native.h3,
                            native.deadline,
                            native.now,
                            native.conn,
                            id,
                            false,
                        ) {
                            native.close(error.code());
                        }
                    }
                }
                Entry::Reserved => {
                    drop(data);
                    live.reject_input(ErrorCode::Message, native);
                }
                _ => {
                    drop(data);
                    native.close(ErrorCode::Internal);
                }
            }
        });
    }

    pub(in crate::manifold) fn retire<'scope, O, D, B>(
        &mut self,
        id: requests::Id,
        mut app: Pin<&mut A>,
        outcome: Outcome,
        native: &mut head::Head<'_, 'scope, 'd, A, O, D, B, ID>,
    ) where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        D: state::State<'d>,
        B: Recv,
    {
        let mut selected = match self.entries.entry(id) {
            Ok(selected) => selected,
            Err(error) => return native.close(error.code()),
        };
        let flow = exchange::Id::new(native.handle, id.stream_id());
        'released: {
            let live = unsafe {
                depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((
                    &selected.entry,
                    selected.entry.slot_index(),
                ))
            };
            let slot = Live::project_raw(live);
            let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
            match unsafe { &mut *place } {
                Entry::Active(task) => {
                    selected.idle();
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                    native.life.observe(Event::TaskCancelled(flow));
                }
                Entry::Streaming(task) => {
                    selected.idle();
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                }
                Entry::Initial(initial, task) => {
                    selected.idle();
                    let task = unsafe { ptr::from_mut(task).read() };
                    let initial = unsafe { take_slot(place, initial) };
                    A::cancel(app.as_mut(), task);
                    Pending::discard(initial, native.h3.h3_mut(), id);
                }
                Entry::Chunk(chunk, task) => {
                    selected.idle();
                    let task = unsafe { ptr::from_mut(task).read() };
                    let chunk = unsafe { take_slot(place, chunk) };
                    A::cancel(app.as_mut(), task);
                    drop(chunk);
                }
                Entry::Response(initial) | Entry::Closing(initial) => {
                    selected.idle();
                    let initial = unsafe { take_slot(place, initial) };
                    Pending::discard(initial, native.h3.h3_mut(), id);
                }
                Entry::Finishing => {
                    selected.idle();
                    unsafe { stop(place) };
                }
                Entry::Incoming(input) => {
                    let proof = native.life.body(flow);
                    let released = self.body_credit.scope(|mut ledger| {
                        let loan = unsafe { ledger.bind_mut(input) };
                        unsafe { stop(place) };
                        let loan = unsafe { loan.into_slot() };
                        match <A::Incoming>::release(loan) {
                            Some(release) => {
                                let result = release.try_abandon(&mut ledger, proof);
                                selected.remove();
                                result.map_err(Error::from)
                            }
                            None => {
                                selected.remove();
                                drop(proof);
                                Ok(())
                            }
                        }
                    });
                    if let Err(error) = released {
                        return native.close(error.code());
                    }
                    break 'released;
                }
                entry @ (Entry::Reserved | Entry::Responding(_) | Entry::Duplex(_)) => {
                    let proof = native.life.body(flow);
                    *entry = Entry::Stopped;
                    selected.remove();
                    drop(proof);
                    break 'released;
                }
                Entry::Stopped => {
                    let proof = native.life.body(flow);
                    selected.remove();
                    drop(proof);
                    if let Err(error) = finish::removed(
                        native.h3,
                        native.deadline,
                        native.now,
                        native.conn,
                        id,
                        false,
                    ) {
                        native.close(error.code());
                    }
                    return;
                }
            }

            selected.entry.discard();
        }
        let retired = finish::removed(
            native.h3,
            native.deadline,
            native.now,
            native.conn,
            id,
            false,
        );
        flow.retire(native.life, outcome);
        if let Err(error) = retired {
            native.close(error.code());
        }
    }

    pub(in crate::manifold) fn stop<'scope, O, B, const SEND_STOP: bool>(
        &mut self,
        id: requests::Id,
        h3: &mut manifold::Session<'d, A::Plan, block::Plan>,
        mut app: Pin<&mut A>,
        life: &mut O,
        conn: &mut scope::Access<'scope, 'd, ID, B>,
        resident: Handle<'scope>,
        flow: exchange::Id<id::Handle<id::Driver<'d>, ID>, stream::Id>,
    ) -> Result<Stop, Error>
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id, Retention = M>,
        B: Recv,
    {
        self.body_credit.scope(|mut ledger| {
            let proof = life.body(flow);
            let mut selected = self.entries.entry(id)?;
            let live = unsafe {
                depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((
                    &selected.entry,
                    selected.entry.slot_index(),
                ))
            };
            let slot = Live::project_raw(live);
            let place = unsafe { ptr::addr_of_mut!((*slot).entry) };
            let finished;
            match unsafe { &mut *place } {
                Entry::Active(task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                    life.observe(Event::TaskCancelled(flow));
                }
                Entry::Streaming(task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    unsafe { stop(place) };
                    A::cancel(app.as_mut(), task);
                }
                Entry::Initial(initial, task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    let initial = unsafe { take_slot(place, initial) };
                    A::cancel(app.as_mut(), task);
                    Pending::discard(initial, h3.h3_mut(), id);
                }
                Entry::Chunk(chunk, task) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let task = unsafe { ptr::from_mut(task).read() };
                    let chunk = unsafe { take_slot(place, chunk) };
                    A::cancel(app.as_mut(), task);
                    drop(chunk);
                }
                Entry::Response(initial) | Entry::Closing(initial) => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    let initial = unsafe { take_slot(place, initial) };
                    Pending::discard(initial, h3.h3_mut(), id);
                }
                Entry::Finishing => {
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    selected.idle();
                    finished = unsafe { ptr::addr_of!((*slot).finished).read() };
                    unsafe { stop(place) };
                }
                Entry::Stopped => {
                    drop(selected);
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Ignored);
                }
                entry @ (Entry::Reserved | Entry::Responding(_)) => {
                    *entry = Entry::Stopped;
                    selected.stop();
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Exchange(0));
                }
                Entry::Duplex(state) => {
                    let state = unsafe { withdraw(place, state) };
                    let bytes = state.input.into_buffer().discard();
                    selected.stop();
                    drop(proof);
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Exchange(bytes));
                }
                Entry::Incoming(input) => {
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { stop(place) };
                    let loan = unsafe { loan.into_slot() };
                    match <A::Incoming>::release(loan) {
                        Some(release) => {
                            let result = release.try_abandon(&mut ledger, proof);
                            selected.stop();
                            result.map_err(Error::from)?;
                        }
                        None => {
                            selected.stop();
                            drop(proof);
                        }
                    }
                    if SEND_STOP {
                        stop_stream(conn, resident, id.stream_id());
                    }
                    return Ok(Stop::Exchange(0));
                }
            }
            if finished {
                selected.entry.discard();
            }
            Ok(Stop::Task)
        })
    }
}

pub(in crate::manifold) fn drive<'scope, 'd, A, O, L, E, B, const ID: u8>(
    state: &mut server::Session<'d, A, ID, L, E, O::Retention>,
    mut app: Pin<&mut A>,
    life: &mut O,
    conn: &mut scope::Access<'scope, 'd, ID, B>,
    handle: id::Handle<id::Driver<'d>, ID>,
    now: clock::Moment<'d>,
    parent: ready::Target<'d>,
) -> ControlFlow<(), Option<requests::Id>>
where
    A: Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, stream::Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: release::Mode,
    L: rotation::Policy<'d>,
    E: state::State<'d>,
    B: Retain<'d>,
{
    use requests::Id;
    use sark_core::life::owners::Projection;

    let Some(mut live) = state.requests.entries.front::<false>() else {
        return ControlFlow::Continue(None);
    };
    let mut native = head::Head {
        h3: &mut state.h3,
        deadline: &mut state.deadline,
        life: &mut *life,
        conn: &mut *conn,
        handle,
        now,
    };
    let indexed = unsafe {
        depot::raw::Proof::<_, Initialized<runtime::Indexed>>::new((
            &live.entry,
            live.entry.slot_index(),
        ))
    };
    let slot = Live::project_raw(indexed);
    let root = unsafe { ptr::addr_of_mut!((*slot).entry) };
    let id;
    let closing;
    let mut task;
    let flush = 'poll: {
        let outcome = 'send: {
            let initial = match unsafe { &mut *root } {
                Entry::Incoming(input) => {
                    let input = ptr::from_mut(input);
                    return state.requests.body_credit.scope(|mut ledger| {
                        let input = unsafe { ledger.bind_mut(&mut *input) };
                        unsafe { stop(root) };
                        let input = unsafe { input.into_slot() };
                        let root = Input {
                            live,
                            slot,
                            origin: PhantomData,
                        };
                        A::poll_input(
                            app.as_mut(),
                            root,
                            input,
                            &mut ledger,
                            &mut native,
                            body::DEFAULT_BUILD_STEP_BUDGET,
                            parent,
                        )
                    });
                }
                Entry::Duplex(duplex) => {
                    let duplex = ptr::from_mut(duplex);
                    let flush = 'duplex: {
                        use crate::conn::io::Resume;
                        use life::exchange::Id;
                        use sark_core::life::owners::Projection;

                        let id = live.id();
                        let mut live = live;
                        let stream = id.stream_id();
                        let target = id.target();
                        let flow = Id::new(native.handle, stream);
                        let state = unsafe { &mut *duplex };
                        if matches!(state.response, Response::Pending) {
                            let commit = match native.h3.h3_mut().reply().prepare(target, {
                                use sark_http::field;
                                field::Response::new(Code::OK, ())
                            }) {
                                Ok(head) => head.commit(None, Boundary::More),
                                Err(error) => Err(error),
                            };
                            match commit {
                                Ok(charge) => {
                                    state.response = Response::Sent;
                                    native.life.observe(Event::ResponseCommitted {
                                        exchange: flow,
                                        body_bytes: 0,
                                        charge,
                                        linked: Default::default(),
                                    });
                                }
                                Err(error) if native.h3.h3().queues.is_pressure(&error) => {
                                    drop(error);
                                    live.queue::<true, false>();
                                    break 'duplex ControlFlow::Continue(());
                                }
                                Err(error) => {
                                    live.entry.get_mut().entry = Entry::Stopped;
                                    live.remove();
                                    use failure::Event;
                                    native.life.failure(Event::Response {
                                        conn: native.handle,
                                        stream,
                                        error: &error,
                                    });
                                    let code = error.code::<false>();
                                    drop(error);
                                    break 'duplex finish::duplex(
                                        Err(code),
                                        native.h3,
                                        native.deadline,
                                        native.life,
                                        native.conn,
                                        native.handle,
                                        native.now,
                                        id,
                                    );
                                }
                            }
                        }

                        let mut bytes = [];
                        let mut output = write::raw::Slice::new(&mut bytes);
                        let (prepared, feed) = state.input.prepare(output.stage(), &mut Vec::new());
                        let step = match prepared {
                            Ok(None) => Transaction::Idle,
                            Err(error) => Transaction::Violation(error),
                            Ok(Some(mut emission)) => {
                                let end = emission.end();
                                if emission.output().is_none() {
                                    match end {
                                        End::Open => Transaction::Committed {
                                            receipt: (),
                                            after: emission.commit(),
                                        },
                                        End::FinishOutput | End::FinishSession => {
                                            match native.h3.h3_mut().reply().finish(target) {
                                                Ok(charge) => {
                                                    Projection::new(native.life).apply(
                                                        Effect::new(
                                                            flow,
                                                            charge,
                                                            Change::StagingAcquired(
                                                                Acquire::StreamChunk,
                                                            ),
                                                        ),
                                                    );
                                                    Transaction::Committed {
                                                        receipt: (),
                                                        after: emission.commit(),
                                                    }
                                                }
                                                Err(error)
                                                    if native
                                                        .h3
                                                        .h3()
                                                        .queues
                                                        .is_pressure(&error) =>
                                                {
                                                    emission.pending(())
                                                }
                                                Err(error) => {
                                                    Transaction::Rejected(emission.reject(error))
                                                }
                                            }
                                        }
                                    }
                                } else {
                                    let boundary = match end {
                                        End::Open => Boundary::More,
                                        End::FinishOutput | End::FinishSession => Boundary::End,
                                    };
                                    let write = native.h3.h3_mut().reply().send(
                                        target,
                                        emission.output(),
                                        boundary,
                                    );
                                    match write {
                                        Ok(charge) => {
                                            Projection::new(native.life).apply(Effect::new(
                                                flow,
                                                charge,
                                                Change::StagingAcquired(Acquire::StreamChunk),
                                            ));
                                            Transaction::Committed {
                                                receipt: (),
                                                after: emission.commit(),
                                            }
                                        }
                                        Err((error, _)) => {
                                            if native.h3.h3().queues.is_pressure(&error) {
                                                emission.pending(())
                                            } else {
                                                Transaction::Rejected(emission.reject(error))
                                            }
                                        }
                                    }
                                }
                            }
                        };
                        let resume = match (&step, &feed) {
                            (
                                Transaction::Pending { .. }
                                | Transaction::Committed {
                                    after: After::Idle | After::Turn,
                                    ..
                                },
                                Feed::Consumed(_),
                            ) => Resume::Ready,
                            _ => Resume::Idle,
                        };
                        if let Feed::Consumed(bytes) = feed
                            && let Err(error) =
                                native.h3.ingress().release(native.conn, stream, bytes)
                        {
                            manifold::close_connection_scoped(native.conn, error.code());
                            drop(error);
                            drop(step);
                            live.idle();
                            break 'duplex ControlFlow::Break(());
                        }
                        if matches!(resume, Resume::Ready)
                            && let Err(error) = native.h3.ingress().resume(native.conn, stream)
                        {
                            manifold::close_connection_scoped(native.conn, error.code());
                            drop(error);
                            drop(step);
                            live.idle();
                            break 'duplex ControlFlow::Break(());
                        }
                        match step {
                            Transaction::Idle => {
                                match state.input.work() {
                                    Work::Idle => live.idle(),
                                    Work::Ready => live.queue::<false, true>(),
                                }
                                ControlFlow::Break(())
                            }
                            Transaction::Pending { .. } => {
                                live.queue::<true, false>();
                                ControlFlow::Continue(())
                            }
                            Transaction::Rejected(error) => {
                                live.entry.get_mut().entry = Entry::Stopped;
                                live.remove();
                                use failure::Event;
                                native.life.failure(Event::Response {
                                    conn: native.handle,
                                    stream,
                                    error: &error,
                                });
                                let code = error.code::<false>();
                                drop(error);
                                finish::duplex(
                                    Err(code),
                                    native.h3,
                                    native.deadline,
                                    native.life,
                                    native.conn,
                                    native.handle,
                                    native.now,
                                    id,
                                )
                            }
                            Transaction::Violation(error) => {
                                live.entry.get_mut().entry = Entry::Stopped;
                                live.remove();
                                let code = match error {
                                    Violation::OutputAfterFinish | Violation::PrefixPending => {
                                        ErrorCode::Internal
                                    }
                                };
                                finish::duplex(
                                    Err(code),
                                    native.h3,
                                    native.deadline,
                                    native.life,
                                    native.conn,
                                    native.handle,
                                    native.now,
                                    id,
                                )
                            }
                            Transaction::Committed {
                                after: After::Finished,
                                ..
                            } => {
                                live.entry.get_mut().entry = Entry::Stopped;
                                live.remove();
                                finish::duplex(
                                    Ok(()),
                                    native.h3,
                                    native.deadline,
                                    native.life,
                                    native.conn,
                                    native.handle,
                                    native.now,
                                    id,
                                )
                            }
                            Transaction::Committed {
                                after: After::Turn, ..
                            } => {
                                live.queue::<false, true>();
                                ControlFlow::Continue(())
                            }
                            Transaction::Committed {
                                after: After::Idle, ..
                            } => {
                                match state.input.work() {
                                    Work::Idle => live.idle(),
                                    Work::Ready => live.queue::<false, true>(),
                                }
                                ControlFlow::Continue(())
                            }
                        }
                    };
                    drop(native);
                    if flush.is_continue() {
                        state.flush_h3(life, conn, handle);
                    }
                    return ControlFlow::Break(());
                }
                Entry::Reserved | Entry::Stopped => {
                    manifold::close_connection_scoped(native.conn, Error::Dispatch.code());
                    return ControlFlow::Break(());
                }
                Entry::Initial(initial, owner) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = false;
                    let cancel = native.h3.ingress().cancelled(
                        native.conn,
                        id.stream_id(),
                        native.life,
                        native.handle,
                    );
                    if !matches!(cancel, Ok(false)) {
                        let owner = unsafe { ptr::from_mut(owner).read() };
                        let initial = unsafe { take_slot(root, initial) };
                        A::cancel(app.as_mut(), owner);
                        Pending::discard(initial, native.h3.h3_mut(), id);
                        break 'poll live.finish(
                            &mut native,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                    }
                    task = Some(unsafe { ptr::from_mut(owner).read() });
                    unsafe { take_slot(root, initial) }
                }
                Entry::Response(initial) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = false;
                    let cancel = native.h3.ingress().cancelled(
                        native.conn,
                        id.stream_id(),
                        native.life,
                        native.handle,
                    );
                    if !matches!(cancel, Ok(false)) {
                        let initial = unsafe { take_slot(root, initial) };
                        Pending::discard(initial, native.h3.h3_mut(), id);
                        break 'poll live.finish(
                            &mut native,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                    }
                    task = None;
                    unsafe { take_slot(root, initial) }
                }
                Entry::Closing(initial) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = true;
                    let cancel = native.h3.ingress().cancelled(
                        native.conn,
                        id.stream_id(),
                        native.life,
                        native.handle,
                    );
                    if !matches!(cancel, Ok(false)) {
                        let initial = unsafe { take_slot(root, initial) };
                        Pending::discard(initial, native.h3.h3_mut(), id);
                        break 'poll live.finish(
                            &mut native,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                    }
                    task = None;
                    unsafe { take_slot(root, initial) }
                }
                Entry::Responding(code) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = true;
                    let cancel = native.h3.ingress().cancelled(
                        native.conn,
                        id.stream_id(),
                        native.life,
                        native.handle,
                    );
                    if !matches!(cancel, Ok(false)) {
                        unsafe { stop(root) };
                        break 'poll live.finish(
                            &mut native,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                    }
                    task = None;
                    let code = *code;
                    unsafe { stop(root) };
                    let method = unsafe { ptr::addr_of!((*slot).method).read() };
                    match native.status(unsafe { vacant(root.cast::<u8>()) }, id, method, code) {
                        Ok(initial) => initial,
                        Err(code) => break 'send Err(code),
                    }
                }
                Entry::Chunk(value, owner) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    let flow = {
                        use life::exchange::Id;
                        Id::new(native.handle, id.stream_id())
                    };
                    closing = false;
                    let cancel = native.h3.ingress().cancelled(
                        native.conn,
                        id.stream_id(),
                        native.life,
                        native.handle,
                    );
                    if !matches!(cancel, Ok(false)) {
                        let owner = unsafe { ptr::from_mut(owner).read() };
                        let chunk = unsafe { take_slot(root, value) };
                        A::cancel(app.as_mut(), owner);
                        drop(chunk);
                        break 'poll live.finish(
                            &mut native,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                    }
                    task = None;
                    let task = unsafe { ptr::from_mut(owner).read() };
                    let owner = unsafe { take_slot(root, value) };
                    let sent = if O::STREAM_CHARGE {
                        native
                            .h3
                            .h3_mut()
                            .reply()
                            .send_with::<On, _>(id.target(), (owner, Boundary::More))
                            .map(Some)
                    } else {
                        native
                            .h3
                            .h3_mut()
                            .reply()
                            .send_with::<Off, _>(id.target(), (owner, Boundary::More))
                            .map(|_| None)
                    };
                    let charge = match sent {
                        Ok(charge) => charge,
                        Err((error, (owner, _))) if native.h3.h3().queues.is_pressure(&error) => {
                            drop(owner.into_uninit());
                            unsafe {
                                ptr::addr_of_mut!(
                                    (*root.cast::<Payload<Plan<Chunk<'d>>, A::Task>>()).other
                                )
                                .write(task);
                                root.cast::<Entry>().write(Entry::Chunk((), ()));
                            }
                            live.queue::<true, false>();
                            break 'poll if native.conn.view().is_closing() {
                                ControlFlow::Break(())
                            } else {
                                ControlFlow::Continue(())
                            };
                        }
                        Err((error, (owner, _))) => {
                            let code = failure::response(native.life, native.handle, id, error);
                            drop(owner);
                            A::cancel(app.as_mut(), task);
                            break 'send Err(code);
                        }
                    };
                    if let Some([charge]) = charge {
                        Projection::new(native.life).apply(Effect::new(
                            flow,
                            charge,
                            Change::StagingAcquired(Acquire::StreamChunk),
                        ));
                    }
                    if A::resume(app.as_mut(), &task).is_continue() {
                        unsafe { root.write(Entry::Streaming(task)) };
                        live.idle();
                        break 'poll if native.conn.view().is_closing() {
                            ControlFlow::Break(())
                        } else {
                            ControlFlow::Continue(())
                        };
                    }
                    A::cancel(app.as_mut(), task);
                    break 'send Err(ErrorCode::Internal);
                }
                Entry::Finishing => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    let flow = {
                        use life::exchange::Id;
                        Id::new(native.handle, id.stream_id())
                    };
                    closing = false;
                    let cancel = native.h3.ingress().cancelled(
                        native.conn,
                        id.stream_id(),
                        native.life,
                        native.handle,
                    );
                    if !matches!(cancel, Ok(false)) {
                        unsafe { stop(root) };
                        break 'poll live.finish(
                            &mut native,
                            id,
                            closing,
                            Ok(Outcome::Cancelled),
                            cancel.err(),
                        );
                    }
                    task = None;
                    unsafe { stop(root) };
                    match native.h3.h3_mut().reply().finish(id.target()) {
                        Ok(charge) => {
                            Projection::new(native.life).apply(Effect::new(
                                flow,
                                charge,
                                Change::StagingAcquired(Acquire::StreamChunk),
                            ));
                            break 'send Ok(Outcome::Completed);
                        }
                        Err(error) if native.h3.h3().queues.is_pressure(&error) => {
                            unsafe { root.write(Entry::Finishing) };
                            live.queue::<true, false>();
                            break 'poll if native.conn.view().is_closing() {
                                ControlFlow::Break(())
                            } else {
                                ControlFlow::Continue(())
                            };
                        }
                        Err(error) => {
                            break 'send Err(failure::response(
                                native.life,
                                native.handle,
                                id,
                                error,
                            ));
                        }
                    }
                }
                Entry::Active(owner) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    let flow = {
                        use life::exchange::Id;
                        Id::new(native.handle, id.stream_id())
                    };
                    closing = false;
                    let cancel = native.h3.ingress().cancelled(
                        native.conn,
                        id.stream_id(),
                        native.life,
                        native.handle,
                    );
                    let outcome = if !matches!(cancel, Ok(false)) {
                        Ok(Outcome::Cancelled)
                    } else {
                        Err(ErrorCode::Internal)
                    };
                    let owner = unsafe { ptr::from_mut(owner).read() };
                    unsafe { stop(root) };
                    A::cancel(app.as_mut(), owner);
                    native.life.observe(Event::TaskCancelled(flow));
                    break 'poll live.finish(&mut native, id, closing, outcome, cancel.err());
                }
                Entry::Streaming(owner) => {
                    id = Id::from_entry(
                        unsafe { ptr::addr_of!((*slot).identity).read() },
                        live.entry.key(),
                    );
                    closing = false;
                    let cancel = native.h3.ingress().cancelled(
                        native.conn,
                        id.stream_id(),
                        native.life,
                        native.handle,
                    );
                    let outcome = if !matches!(cancel, Ok(false)) {
                        Ok(Outcome::Cancelled)
                    } else {
                        Err(ErrorCode::Internal)
                    };
                    let owner = unsafe { ptr::from_mut(owner).read() };
                    unsafe { stop(root) };
                    A::cancel(app.as_mut(), owner);
                    break 'poll live.finish(&mut native, id, closing, outcome, cancel.err());
                }
            };
            match native.send(initial, id) {
                Ok(ControlFlow::Break(owner)) => {
                    drop(owner.into_uninit());
                    unsafe {
                        if let Some(task) = task {
                            ptr::addr_of_mut!(
                                (*root.cast::<Payload<Pending<'d, O::Retention>, A::Task>>()).other
                            )
                            .write(task);
                            root.cast::<Entry>().write(Entry::Initial((), ()));
                        } else {
                            root.cast::<Entry>().write(if closing {
                                Entry::Closing(())
                            } else {
                                Entry::Response(())
                            });
                        }
                    }
                    live.queue::<true, false>();
                    break 'poll if native.conn.view().is_closing() {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    };
                }
                Ok(ControlFlow::Continue(Complete(outcome))) => Ok(outcome),
                Ok(ControlFlow::Continue(response::State::Streaming)) => {
                    if let Some(owner) = task.take() {
                        if A::resume(app.as_mut(), &owner).is_continue() {
                            unsafe { root.write(Entry::Streaming(owner)) };
                            live.idle();
                            break 'poll if native.conn.view().is_closing() {
                                ControlFlow::Break(())
                            } else {
                                ControlFlow::Continue(())
                            };
                        }
                        task = Some(owner);
                    }
                    Err(ErrorCode::Internal)
                }
                Err(code) => Err(code),
            }
        };
        if let Some(task) = task {
            A::cancel(app, task);
        }
        live.finish(&mut native, id, closing, outcome, None)
    };
    drop(native);
    if flush.is_continue() {
        state.flush_h3(life, conn, handle);
    }
    ControlFlow::Break(())
}

pub(in crate::manifold) unsafe fn stop<I, C, D, T, R, B>(entry: *mut Entry<I, C, D, T, R, B>) {
    unsafe { entry.cast::<Entry>().write(Entry::Stopped) };
}

pub(in crate::manifold) unsafe fn take_slot<'a, I, C, D, T, R, B, V>(
    entry: *mut Entry<I, C, D, T, R, B>,
    value: &'a mut V,
) -> slot::Occupied<'a, V> {
    let value = ptr::from_mut(value).cast::<MaybeUninit<V>>();
    unsafe {
        stop(entry);
        slot::raw::Vacant::new(&mut *value).assume_init()
    }
}

unsafe fn withdraw<I, C, D, T, R, B, V>(entry: *mut Entry<I, C, D, T, R, B>, field: *mut V) -> V {
    let owned = unsafe { field.read() };
    unsafe { entry.write(Entry::Stopped) };
    owned
}

pub(in crate::manifold) fn stop_stream<'scope, 'd, B: Recv, const ID: u8>(
    conn: &mut scope::Access<'scope, 'd, ID, B>,
    resident: Handle<'scope>,
    stream: stream::Id,
) {
    use dope_quic::errors::Code;
    use dope_quic::wire::stream::Direction;
    if !matches!(stream.direction(), Direction::Bidi) {
        return;
    }
    let code = ErrorCode::RequestCancelled;
    let app = Code::from_u16(code.wire_code());
    if let Err(error) = conn.try_stop(resident, app) {
        let error: manifold::Error = error.into();
        manifold::close_connection_scoped(conn, error.code());
    }
}

pub(in crate::manifold) unsafe fn vacant<'a, T>(tag: *mut u8) -> slot::raw::Vacant<'a, T> {
    let value = unsafe { ptr::addr_of_mut!((*tag.cast::<Payload<MaybeUninit<T>>>()).value) };
    unsafe { slot::raw::Vacant::new(&mut *value) }
}
