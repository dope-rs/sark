use std::pin;

use dope::core::{
    driver::{
        self,
        schedule::{app, ready},
    },
    executor::task::{context, storage::fixed::schedule},
};
use dope_quic::{
    conn::{id, scope},
    stream,
    wire::stream::Id,
};
use sark_core::life::{self, exchange};
use sark_http::payload::response::dispatch::chunk::Chunk;

use crate::manifold::{
    self,
    server::{self, deadline::state::State, failure, rotation},
};

pub(in crate::manifold::server) mod ingress;
pub(super) mod receive;

#[doc(hidden)]
pub fn reply_fixed<'scope, 'd, D, V, A, O, L, E, B, S, const ID: u8>(
    state: &mut server::Session<'d, A, ID, L, E, O::Retention>,
    conn: &mut scope::Access<'scope, 'd, ID, B>,
    life: &mut O,
    target: server::Handle<'d, ID>,
    now: dope::core::driver::schedule::clock::Moment<'d>,
    request: sark_http::request::Id<'d>,
    value: V,
    source: S,
) where
    A: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
    V: sark_http::payload::response::dispatch::Response<'d, 'd, D, std::convert::Infallible>,
    S: sark_core::manifold::task::response::StreamSlot<V::Stream, Owner = ()>,
{
    let handle = target.connection();
    let flush = match state.requests.entries.entry(target.request()) {
        Ok(reply) => reply.reply_fixed::<D, V, _, _, _, _>(
            &mut state.h3,
            &mut state.deadline,
            life,
            conn,
            handle,
            now,
            request,
            value,
            source,
        ),
        Err(error) => {
            manifold::close_connection_scoped(conn, server::request_error_code(error));
            drop(value);
            false
        }
    };
    if flush {
        state.flush_h3(life, conn, handle);
    }
    let active = state.has_work();
    let due = state.deadline();
    conn.set_ready(active);
    conn.sync_deadline(due);
}

pub fn idle(build: bool, parent: ready::Target<'_>) -> o3::mem::quota::Admission<app::step::Flow> {
    if build {
        parent.wake();
    }
    o3::mem::quota::Admission::Empty
}

pub fn drive<'brand, 'scope, 'turn, 'd, A, O, L, E, B, Auth, const ID: u8>(
    tasks: pin::Pin<
        &mut dope::core::executor::task::storage::scope::Scope<
            'brand,
            dope::core::executor::task::storage::fixed::schedule::Storage<
                'd,
                A::Queued,
                driver::route::KeyTag<ID>,
                server::Handle<'d, ID>,
                server::Handle<'d, ID>,
            >,
        >,
    >,
    quotas: &mut A::Quotas,
    conns: dope_quic::runtime::mux::router::Set<
        'scope,
        'd,
        Auth,
        server::Session<'d, A, ID, L, E, O::Retention>,
        ID,
        B,
    >,
    life: &mut O,
    build: bool,
    parent: ready::Target<'d>,
    work: app::Work<'turn, 'd>,
    driver: &mut driver::Local<'d>,
) -> o3::mem::quota::Admission<app::step::Flow>
where
    A: server::Application<'d, ID>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
    Auth: dope_quic::runtime::mux::auth::Mode<'d, ID, Identity = id::Driver<'d>>,
{
    use dope::core::executor::task::storage::fixed::schedule::result::Selection;
    use o3::mem::quota::Admission;

    let now = driver.driver_ref().clock().now();
    let mut tasks = tasks.scope();
    let item = match tasks.as_mut().select(ready::task::owner::Scope::Any, work) {
        Selection::Idle => return idle(build, parent),
        Selection::Yielded => {
            if build {
                parent.wake();
            }
            return Admission::Exhausted;
        }
        Selection::Ready(item) => item,
    };
    let (selected, context, permit) = item.into_parts(driver);
    Admission::Item(A::poll_selected(
        selected, context, permit, quotas, conns, life, build, parent, now,
    ))
}

fn pending<'plane, 'd, Q, O, const ID: u8>(
    selected: o3::mem::Lease<
        schedule::selected::State<'plane, 'd, Q, server::Handle<'d, ID>, server::Handle<'d, ID>>,
        o3::mem::lease::Open,
    >,
    requeue: bool,
    life: &mut O,
    build: bool,
    parent: ready::Target<'d>,
) -> app::step::Flow
where
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>,
{
    let mut entry = if requeue {
        selected.into_parts().0.enqueue()
    } else {
        selected.into_parts().0.idle()
    };
    let target = *entry.target();
    life.observe(life::Event::TaskPollPending(exchange::Id::new(
        target.connection(),
        target.stream(),
    )));
    if build {
        parent.wake();
    }
    let active = requeue
        || !matches!(
            entry.try_wake(ready::task::owner::Scope::Any),
            schedule::queue::Wake::Idle,
        );
    if build || active {
        app::step::Flow::Batch
    } else {
        app::step::Flow::Yield
    }
}

fn flow<'d, const ID: u8>(
    queue: pin::Pin<&schedule::queue::Owned<'d, server::Handle<'d, ID>>>,
    build: bool,
) -> app::step::Flow {
    let active = !matches!(
        queue.readiness(ready::task::owner::Scope::Any),
        schedule::queue::Wake::Idle,
    );
    if build || active {
        app::step::Flow::Batch
    } else {
        app::step::Flow::Yield
    }
}

/// # Safety
/// The pointers name this selected Future variant. F is its only field requiring Drop.
/// STREAM preserves the original stream future's F-before-Context destruction.
pub unsafe fn poll_fixed<
    'plane,
    'call,
    'scope,
    'turn,
    'd,
    R,
    V,
    F,
    A,
    O,
    L,
    E,
    B,
    Auth,
    S,
    const ID: u8,
    const N: usize,
    const STREAM: bool,
>(
    mut selected: o3::mem::Lease<
        schedule::selected::State<
            'plane,
            'd,
            A::Queued,
            server::Handle<'d, ID>,
            server::Handle<'d, ID>,
        >,
        o3::mem::lease::Open,
    >,
    mut context: context::Context<'call, 'd>,
    permit: app::Permit<'turn, 'd>,
    mut future: std::ptr::NonNull<F>,
    request: *const sark_http::request::Id<'d>,
    quota: [&mut u32; N],
    source: S,
    conns: dope_quic::runtime::mux::router::Set<
        'scope,
        'd,
        Auth,
        server::Session<'d, A, ID, L, E, O::Retention>,
        ID,
        B,
    >,
    life: &mut O,
    build: bool,
    parent: ready::Target<'d>,
    now: driver::schedule::clock::Moment<'d>,
) -> app::step::Flow
where
    'd: 'call,
    'turn: 'call,
    A: server::Application<'d, ID>,
    F: dope::core::executor::task::Fiber<'d, Output = V>,
    V: sark_http::payload::response::dispatch::Response<'d, 'd, R, std::convert::Infallible>,
    S: sark_core::manifold::task::response::StreamSlot<V::Stream, Owner = ()>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
    Auth: dope_quic::runtime::mux::auth::Mode<'d, ID, Identity = id::Driver<'d>>,
{
    const {
        assert!(N <= 1);
    }
    // SAFETY: the static variant projection retains this selected task's final F field.
    let (output, _) = unsafe {
        dope::core::executor::task::context::raw::poll(
            pin::Pin::new_unchecked(future.as_mut()),
            context.admitted(permit),
        )
    };
    let value = match output {
        std::task::Poll::Pending => {
            let requeue = context.take_requeue();
            drop(context);
            return pending(selected, requeue, life, build, parent);
        }
        std::task::Poll::Ready(value) => value,
    };
    // SAFETY: this unchanged request-id field belongs to the same ready variant.
    let request = unsafe { request.read() };
    let queue = selected.parts_mut().0.owners();
    let target = if STREAM {
        let mut state = selected.into_parts().0;
        let target = *state.target();
        // SAFETY: F is the variant's only field with destruction obligations.
        unsafe { future.as_ptr().drop_in_place() };
        let _ = context.take_requeue();
        drop(context);
        let entry = state.idle();
        // SAFETY: F is destroyed, id is Copy, and no source field is published.
        unsafe { entry.discard_uninit() };
        target
    } else {
        let _ = context.take_requeue();
        drop(context);
        selected.into_parts().0.discard()
    };
    for remaining in quota {
        *remaining += 1;
    }
    if build {
        parent.wake();
    }
    let connection = match conns.select_application(target.connection()) {
        Ok(connection) => connection,
        Err(_) => {
            let flow = flow(queue, build);
            drop(value);
            return flow;
        }
    };
    connection.run(|state, mut conn| {
        reply_fixed::<R, V, A, O, L, E, B, S, ID>(
            state, &mut conn, life, target, now, request, value, source,
        );
    });
    flow(queue, build)
}

/// # Safety
/// The pointers select the Future and the final Body fields of this same queued variant.
pub unsafe fn poll_stream<
    'plane,
    'call,
    'scope,
    'turn,
    'd,
    R,
    V,
    F,
    A,
    O,
    L,
    E,
    B,
    Auth,
    Tag: Copy,
    const ID: u8,
    const N: usize,
>(
    mut selected: o3::mem::Lease<
        schedule::selected::State<
            'plane,
            'd,
            A::Queued,
            server::Handle<'d, ID>,
            server::Handle<'d, ID>,
        >,
        o3::mem::lease::Open,
    >,
    mut context: context::Context<'call, 'd>,
    permit: app::Permit<'turn, 'd>,
    mut future: std::ptr::NonNull<F>,
    request: *const sark_http::request::Id<'d>,
    body: *mut std::mem::MaybeUninit<V::Stream>,
    held: *mut bool,
    tag: *mut Tag,
    body_tag: Tag,
    quota: [&mut u32; N],
    conns: dope_quic::runtime::mux::router::Set<
        'scope,
        'd,
        Auth,
        server::Session<'d, A, ID, L, E, O::Retention>,
        ID,
        B,
    >,
    life: &mut O,
    build: bool,
    parent: ready::Target<'d>,
    now: driver::schedule::clock::Moment<'d>,
) -> app::step::Flow
where
    'd: 'call,
    'turn: 'call,
    A: server::Application<'d, ID>,
    F: dope::core::executor::task::Fiber<'d, Output = V>,
    V: sark_http::payload::response::dispatch::Response<'d, 'd, R, std::convert::Infallible>,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
    Auth: dope_quic::runtime::mux::auth::Mode<'d, ID, Identity = id::Driver<'d>>,
{
    const {
        assert!(N <= 1);
    }
    let (output, _) = unsafe {
        dope::core::executor::task::context::raw::poll(
            pin::Pin::new_unchecked(future.as_mut()),
            context.admitted(permit),
        )
    };
    let value = match output {
        std::task::Poll::Pending => {
            let requeue = context.take_requeue();
            drop(context);
            return pending(selected, requeue, life, build, parent);
        }
        std::task::Poll::Ready(value) => value,
    };
    let request = unsafe { request.read() };
    let queue = selected.parts_mut().0.owners();
    // The opened Lease must end before F's destruction invalidates its variant.
    let mut selected = selected.into_parts().0;
    let target = *selected.target();
    unsafe { future.as_ptr().drop_in_place() };
    let _ = context.take_requeue();
    drop(context);
    let entry = selected.idle();
    if build {
        parent.wake();
    }
    let connection = match conns.select_application(target.connection()) {
        Ok(connection) => connection,
        Err(_) => {
            let flow = flow(queue, build);
            drop(value);
            // SAFETY: no source has been installed; only the original binding remains.
            unsafe { entry.discard_uninit() };
            for remaining in quota {
                *remaining += 1;
            }
            return flow;
        }
    };
    connection.run(|state, mut conn| {
        let handle = target.connection();
        let flush = match state.requests.entries.entry(target.request()) {
            Ok(root) => unsafe {
                root.reply_stream::<R, V, _, _, _, Tag, N>(
                    &mut state.h3,
                    &mut state.deadline,
                    life,
                    &mut conn,
                    handle,
                    now,
                    request,
                    value,
                    entry,
                    body,
                    held,
                    tag,
                    body_tag,
                    quota,
                )
            },
            Err(error) => {
                manifold::close_connection_scoped(&mut conn, server::request_error_code(error));
                drop(value);
                unsafe { entry.discard_uninit() };
                for remaining in quota {
                    *remaining += 1;
                }
                false
            }
        };
        if flush {
            state.flush_h3(life, &mut conn, handle);
        }
        conn.set_ready(state.has_work());
        conn.sync_deadline(state.deadline());
    });
    flow(queue, build)
}

/// # Safety
/// stream and held select this entry's initialized Body variant.
pub unsafe fn poll_body<
    'plane,
    'call,
    'scope,
    'turn,
    'd,
    S,
    A,
    O,
    L,
    E,
    B,
    Auth,
    const ID: u8,
    const N: usize,
>(
    mut selected: o3::mem::Lease<
        schedule::selected::State<
            'plane,
            'd,
            A::Queued,
            server::Handle<'d, ID>,
            server::Handle<'d, ID>,
        >,
        o3::mem::lease::Open,
    >,
    mut context: context::Context<'call, 'd>,
    permit: app::Permit<'turn, 'd>,
    mut stream: std::ptr::NonNull<S>,
    held: *mut bool,
    quota: [&mut u32; N],
    conns: dope_quic::runtime::mux::router::Set<
        'scope,
        'd,
        Auth,
        server::Session<'d, A, ID, L, E, O::Retention>,
        ID,
        B,
    >,
    life: &mut O,
    build: bool,
    parent: ready::Target<'d>,
    now: driver::schedule::clock::Moment<'d>,
) -> app::step::Flow
where
    'd: 'call,
    'turn: 'call,
    A: server::Application<'d, ID>,
    S: dope::core::executor::task::Stream<'d>,
    S::Item: TryInto<Chunk<'d>>,
    <S::Item as TryInto<Chunk<'d>>>::Error: std::fmt::Debug,
    O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id>
        + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
    O::Retention: dope_quic::stream::release::Mode,
    L: rotation::Policy<'d>,
    E: State<'d>,
    B: stream::Retain<'d>,
    Auth: dope_quic::runtime::mux::auth::Mode<'d, ID, Identity = id::Driver<'d>>,
{
    const {
        assert!(N <= 1);
    }
    let admission = context.admitted(permit);
    let output = if unsafe { held.read() } {
        drop(admission);
        std::task::Poll::Pending
    } else {
        match unsafe {
            dope::core::executor::task::context::raw::poll_next(
                pin::Pin::new_unchecked(stream.as_mut()),
                admission,
            )
        } {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Some(item)) => {
                unsafe { held.write(true) };
                std::task::Poll::Ready(Some(item.try_into()))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
        }
    };
    let requeue = context.take_requeue();
    drop(context);
    let item = match output {
        std::task::Poll::Pending => {
            return pending(selected, requeue, life, build, parent);
        }
        std::task::Poll::Ready(item) => item,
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
                life.failure(failure::Event::Response {
                    conn: target.connection(),
                    stream: target.stream(),
                    error: &error,
                });
                drop(error);
                let connection = match conns.select_application(target.connection()) {
                    Ok(connection) => connection,
                    Err(_) => {
                        let flow = flow(queue, build);
                        entry.discard();
                        for remaining in quota {
                            *remaining += 1;
                        }
                        return flow;
                    }
                };
                connection.run(|state, mut conn| {
                    let handle = target.connection();
                    let flush = match state.requests.entries.entry(target.request()) {
                        Ok(root) => {
                            entry.discard();
                            for remaining in quota {
                                *remaining += 1;
                            }
                            root.end_stream(
                                &mut state.h3,
                                &mut state.deadline,
                                life,
                                &mut conn,
                                handle,
                                now,
                                Err(crate::frame::ErrorCode::Internal),
                            )
                        }
                        Err(error) => {
                            manifold::close_connection_scoped(
                                &mut conn,
                                server::request_error_code(error),
                            );
                            entry.discard();
                            for remaining in quota {
                                *remaining += 1;
                            }
                            false
                        }
                    };
                    if flush {
                        state.flush_h3(life, &mut conn, handle);
                    }
                    conn.set_ready(state.has_work());
                    conn.sync_deadline(state.deadline());
                });
                return flow(queue, build);
            }
        };
        let connection = match conns.select_application(target.connection()) {
            Ok(connection) => connection,
            Err(_) => {
                let flow = flow(queue, build);
                drop(item);
                entry.discard();
                for remaining in quota {
                    *remaining += 1;
                }
                return flow;
            }
        };
        connection.run(|state, mut conn| {
            let handle = target.connection();
            let flush = match state.requests.entries.entry(target.request()) {
                Ok(root) => unsafe {
                    root.reply_chunk(
                        &mut state.h3,
                        &mut state.deadline,
                        life,
                        &mut conn,
                        handle,
                        now,
                        item,
                        entry,
                        held,
                        quota,
                    )
                },
                Err(error) => {
                    manifold::close_connection_scoped(&mut conn, server::request_error_code(error));
                    drop(item);
                    entry.discard();
                    for remaining in quota {
                        *remaining += 1;
                    }
                    false
                }
            };
            if flush {
                state.flush_h3(life, &mut conn, handle);
            }
            conn.set_ready(state.has_work());
            conn.sync_deadline(state.deadline());
        });
    } else {
        let target = selected.into_parts().0.discard();
        for remaining in quota {
            *remaining += 1;
        }
        if build {
            parent.wake();
        }
        if let Ok(connection) = conns.select_application(target.connection()) {
            connection.run(|state, mut conn| {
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
                        manifold::close_connection_scoped(
                            &mut conn,
                            server::request_error_code(error),
                        );
                        false
                    }
                };
                if flush {
                    state.flush_h3(life, &mut conn, handle);
                }
                conn.set_ready(state.has_work());
                conn.sync_deadline(state.deadline());
            });
        }
    }
    flow(queue, build)
}

/// The original final task storage for a response that actually supplies a Stream.
pub struct Streams<'slot, 'brand, 'd, Flat, Case, const ID: u8, const N: usize> {
    pub scope: dope::core::executor::task::storage::scope::Scope<
        'brand,
        pin::Pin<
            &'slot mut schedule::Storage<
                'd,
                Flat,
                driver::route::KeyTag<ID>,
                server::Handle<'d, ID>,
                server::Handle<'d, ID>,
            >,
        >,
    >,
    pub quota: [&'slot mut u32; N],
    pub target: server::Handle<'d, ID>,
    pub parent: dope::core::executor::task::context::wake::RootWaker<'d>,
    pub tag: Case,
}

impl<'slot, 'brand, 'd, Flat, Case, S, const ID: u8, const N: usize>
    sark_core::manifold::task::response::StreamSlot<S>
    for Streams<'slot, 'brand, 'd, Flat, Case, ID, N>
where
    Case: schedule::selected::Variant<Flat, Value = sark_core::manifold::task::Body<Case, S>>,
{
    type Owner = Result<
        Option<(
            schedule::Id<'brand, 'd, driver::route::KeyTag<ID>>,
            schedule::selected::Entry<
                'slot,
                'd,
                Flat,
                server::Handle<'d, ID>,
                server::Handle<'d, ID>,
                Case,
            >,
            [&'slot mut u32; N],
        )>,
        schedule::queue::Error<server::Handle<'d, ID>>,
    >;

    fn insert(mut self, source: Option<S>) -> Self::Owner {
        const {
            assert!(N <= 1);
        }
        let Some(source) = source else {
            return Ok(None);
        };
        if self.quota.first().is_some_and(|remaining| **remaining == 0) {
            drop(source);
            return Err(schedule::queue::Error::Task(ready::task::Error::Capacity {
                requested: std::num::NonZero::<usize>::MIN,
                available: 0,
            }));
        }
        let admission = match self.scope.into_admission(
            ready::task::owner::Owner::from(self.target.connection()),
            self.parent,
        ) {
            Ok(admission) => admission,
            Err(error) => {
                drop(source);
                return Err(error);
            }
        };
        let (id, state) = admission.install::<Case>(
            sark_core::manifold::task::Body {
                tag: self.tag,
                held: true,
                stream: source,
            },
            self.target,
        );
        for remaining in self.quota.iter_mut() {
            **remaining -= 1;
        }
        Ok(Some((id, state.idle(), self.quota)))
    }
}
