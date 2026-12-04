use crate::{
    conn::{DataBlock, event},
    frame::numbers::{self, ErrorCode},
    server::{
        self, payload, response,
        task::{
            self, Connection, identify, registry,
            input::reject,
            timers::Transitions,
        },
    },
    stream,
};
use dope::core::{
    driver::{
        route::Identity,
        schedule::{clock::timer::Timer, ready::task::owner},
    },
    executor::task::{
        Fiber,
        context::wake,
        storage::{
            Scope,
            fixed::{self, schedule, schedule::queue},
        },
    },
};
use dope::manifold::network::listener::conn;
use o3::{
    base::num::Epoch,
    depot::{arena::slab::external, array::Index, map::direct, queue::indexed::lanes::entry},
    mem::{Return, slot},
};
use sark_core::{
    body::{self, admit, credit, flow},
    deadline::timeline::Transition,
    decode::incoming,
    life,
    manifold::{
        schedule::ControlTurn,
        stream::Boundary,
        task::{Body, Error, Storage, response::StreamSlot},
    },
    route,
};
use sark_http::{field::metadata::section::rules, request::Id};
use std::{convert::Infallible, num::NonZero, pin::Pin, task::Poll};

pub struct Streams<'slot, 'brand, 'd, F, ID: Identity + 'd, Case, Q> {
    pub scope: Scope<'brand, Pin<&'slot mut schedule::Pool<'d, F, ID, server::Target<'d, ID>>>>,
    pub table: &'slot mut registry::Table,
    pub index:
        &'slot mut direct::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
    pub quota: Q,
    pub connection: conn::Id<'d, ID>,
    pub key: stream::Key,
    pub parent: wake::RootWaker<'d>,
    pub tag: Case,
}

impl<'slot, 'brand, 'd, F, ID, Case, S, const N: usize> StreamSlot<S>
    for Streams<'slot, 'brand, 'd, F, ID, Case, [&'slot mut u32; N]>
where
    ID: Identity + 'd,
    Case: schedule::raw::Variant<F, Value = Body<Case, S>>,
{
    type Owner = Result<
        Option<(
            schedule::raw::Record<
                'slot,
                'd,
                F,
                server::Target<'d, ID>,
                schedule::raw::Attached<'slot, 'd, server::Target<'d, ID>>,
                Case,
            >,
            registry::Entry<'slot, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
            [&'slot mut u32; N],
        )>,
        numbers::ErrorCode,
    >;

    fn insert(self, source: Option<S>) -> Self::Owner {
        const {
            assert!(N <= 1);
        }
        let Some(source) = source else {
            return Ok(None);
        };
        let binding = match self.table.vacant(self.index, self.key) {
            Ok(binding) => binding,
            Err(error) => {
                drop(source);
                return Err(error.code());
            }
        };
        let mut quota = self.quota;
        if quota.first().is_some_and(|left| **left == 0) {
            drop(source);
            drop(binding);
            return Err(numbers::ErrorCode::RefusedStream);
        }
        let admitted = match self
            .scope
            .into_admit(owner::Owner::from(self.connection), self.parent)
        {
            Ok(admitted) => admitted,
            Err(error) => {
                drop(source);
                drop(binding);
                return Err(ErrorCode::from(
                    Error::Admission(error).rejection(),
                ));
            }
        };
        let target = binding.target();
        let (id, state) = admitted.install::<Case>(
            Body {
                tag: self.tag,
                held: true,
                stream: source,
            },
            target,
        );
        for left in &mut quota {
            **left -= 1;
        }
        let binding = binding.insert(id);
        let state = state.idle();
        Ok(Some((state, binding, quota)))
    }
}

impl<'slot, 'brand, 'd, Flat, ID, Case, const TOTAL: usize>
    Streams<'slot, 'brand, 'd, Flat, ID, Case, &'slot mut [u32; TOTAL]>
where
    ID: Identity + 'd,
    Flat: Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy,
{
    pub unsafe fn finished<
        'row,
        'value,
        'env,
        I,
        Q,
        C,
        Tag: Copy,
        O,
        Future,
        S,
        K,
        F,
        M,
        const INDEX: usize,
        const QUOTA: usize,
        const LIVE: bool,
    >(
        self,
        row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        mut value: credit::raw::Loan<
            slot::Occupied<'value, task::Product<'d, Tag, Q, admit::Finished>>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        mode: &mut M,
    ) -> ControlTurn<DataBlock>
    where
        I: task::raw::Incoming<'d>,
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Case: schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        use dope::core::driver::schedule::ready::task::Error;

        const {
            assert!(QUOTA <= 1);
            assert!(QUOTA == 0 || INDEX < TOTAL);
        }
        let key = row.key();
        let call = identify(self.connection, key);
        let mut evidence = mode.body(call);
        let receiver = incoming::raw::Buffered::body(value.reborrow());
        let part = match flow::raw::Codec::step_closed(receiver, ledger, &mut evidence, budget) {
            Poll::Pending => {
                drop(evidence);
                drop(value.into_uninit());
                let mut row = unsafe { row.assume_init() };
                row.move_to_back(Index::at::<7>());
                return ControlTurn::idle();
            }
            Poll::Ready(Err(error)) => {
                drop(evidence);
                M::diagnostic(mode, &error);
                let code = ErrorCode::from(C::reject(&error));
                let code = match unsafe {
                    task::raw::release_request(row, value, ledger, self.connection, mode)
                } {
                    Ok(()) => code,
                    Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                };
                self.reset(carrier, key, code, mode);
                drop(error);
                return ControlTurn::idle();
            }
            Poll::Ready(Ok(part)) => part,
        };
        let id = value.prefix;
        let request =
            incoming::raw::Buffered::request::<Q, _, _>(value, part, ledger, &mut evidence);
        drop(evidence);
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::HandlerStarted);
        }
        let binding = match self.table.vacant(self.index, key) {
            Ok(binding) => binding,
            Err(error) => {
                self.reset(carrier, key, error.code(), mode);
                drop(request);
                drop(row.into_uninit());
                return ControlTurn::idle();
            }
        };
        let admitted = if QUOTA != 0 && self.quota[INDEX] == 0 {
            Err(queue::Error::Task(Error::Capacity {
                requested: NonZero::<usize>::MIN,
                available: 0,
            }))
        } else {
            self.scope
                .into_admit(owner::Owner::from(self.connection), self.parent)
        };
        match admitted {
            Ok(admitted) => {
                let target = binding.target();
                let (id, state) =
                    admitted.start(self.tag, *maker, (request, *app, *timer), id, target);
                Return::return_item(state, ());
                if QUOTA != 0 {
                    self.quota[INDEX] -= 1;
                }
                drop(binding.insert(id));
                mode.observe(life::Event::TaskAdmitted(call));
            }
            Err(error) => {
                drop(request);
                drop(binding);
                use sark_core::manifold::task::Error;
                let code = ErrorCode::from(Error::Admission(error).rejection());
                reject::raw::close::<_, _, _, _, true>(carrier, call, code, mode);
            }
        }
        drop(row.into_uninit());
        ControlTurn::idle()
    }

    pub unsafe fn consume<
        'row,
        'value,
        'env,
        I,
        Q,
        C,
        Tag: Copy,
        O,
        Future,
        S,
        K,
        F,
        M,
        const INDEX: usize,
        const QUOTA: usize,
        const LIVE: bool,
        const DATA: usize,
    >(
        self,
        row: entry::raw::Slot<'row, stream::Key, I, 9, LIVE>,
        mut value: credit::raw::Loan<slot::raw::Vacant<'value, I>, O>,
        done_tag: Tag,
        data: [event::raw::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        budget: NonZero<usize>,
        carrier: &mut Connection<'d, F>,
        maker: &K,
        app: &&'env S,
        timer: &Timer<'d>,
        limits: &server::Config,
        mode: &mut M,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: task::raw::Incoming<'d>,
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible, Codec = C>,
        C: flow::raw::Codec<'d>,
        Case: schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        const {
            assert!(DATA <= 1);
        }
        let key = row.key();
        let call = identify(self.connection, key);
        if DATA != 0 {
            if let Some(observer) = mode.observer() {
                Transitions::transition(observer, call.stream(), Transition::BodyProgress);
            }
            if matches!(boundary, Boundary::End) {
                mode.observe(life::Event::InputFinished(call));
            }
        }
        let mut evidence = mode.body(call);
        for data in data {
            let (source, permit) = data.into_parts();
            let result = {
                let mut borrowed = value.reborrow();
                let product = borrowed
                    .as_mut_ptr()
                    .cast::<task::Product<'d, Tag, Q, admit::Open>>();
                let max = unsafe { (*product.as_ptr()).body.bound() };
                let borrowed = unsafe { borrowed.project(product) };
                unsafe {
                    flow::raw::Receiver::join(
                        &mut incoming::raw::Buffered::body(borrowed),
                        ledger,
                        &mut evidence,
                        source,
                        carrier.ingress_root(),
                        limits.request(max),
                        limits.connection(),
                    )
                }
            };
            match result {
                Ok(()) => drop(permit),
                Err(flow::PushError::Body(error)) => {
                    drop(permit);
                    drop(evidence);
                    M::diagnostic(mode, &error);
                    let code = payload::Error::Body(error).code();
                    let product = value
                        .as_mut_ptr()
                        .cast::<task::Product<'d, Tag, Q, admit::Open>>();
                    let value = unsafe { value.project(product) };
                    let code = match unsafe {
                        task::raw::release_request(row, value, ledger, self.connection, mode)
                    } {
                        Ok(()) => code,
                        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                    };
                    self.reset(carrier, key, code, mode);
                    return ControlTurn::idle();
                }
                Err(flow::PushError::Codec(error)) => {
                    drop(evidence);
                    M::diagnostic(mode, error.error());
                    let code = ErrorCode::from(C::reject_join(error.error()));
                    drop(error);
                    drop(permit);
                    let product = value
                        .as_mut_ptr()
                        .cast::<task::Product<'d, Tag, Q, admit::Open>>();
                    let value = unsafe { value.project(product) };
                    let code = match unsafe {
                        task::raw::release_request(row, value, ledger, self.connection, mode)
                    } {
                        Ok(()) => code,
                        Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
                    };
                    self.reset(carrier, key, code, mode);
                    return ControlTurn::idle();
                }
            }
        }
        if DATA != 0 && matches!(boundary, Boundary::More) {
            let mut borrowed = value.reborrow();
            let product = borrowed
                .as_mut_ptr()
                .cast::<task::Product<'d, Tag, Q, admit::Open>>();
            let progress = flow::raw::Codec::poll_open(
                incoming::raw::Buffered::body(unsafe { borrowed.project(product) }),
                ledger,
                &mut evidence,
                budget,
            );
            drop(evidence);
            let product = value
                .as_mut_ptr()
                .cast::<task::Product<'d, Tag, Q, admit::Open>>();
            let value = unsafe { value.project(product) };
            unsafe {
                use crate::server::task::input::admit::raw::opened;
                opened::<ID, I, Flat, Case, C, _, _, _, _, LIVE>(
                    row, value, progress, ledger, carrier, self, mode,
                )
            };
            return ControlTurn::idle();
        }
        if let Err(error) =
            unsafe { task::Product::<'d, Tag, Q, admit::Open>::close(&mut value, done_tag) }
        {
            let product = value
                .as_mut_ptr()
                .cast::<task::Product<'d, Tag, Q, admit::Open>>();
            let value = unsafe { value.project(product) };
            drop(evidence);
            M::diagnostic(mode, &error);
            let code = payload::Error::Body(error).code();
            let code = match unsafe {
                task::raw::release_request(row, value, ledger, self.connection, mode)
            } {
                Ok(()) => code,
                Err(error) => payload::Error::Body(body::Error::Credit(error)).code(),
            };
            self.reset(carrier, key, code, mode);
            return ControlTurn::idle();
        }
        let target = value
            .as_mut_ptr()
            .cast::<task::Product<'d, Tag, Q, admit::Finished>>();
        let value = unsafe { value.project(target) };
        drop(evidence);
        unsafe {
            self.finished::<I, Q, C, Tag, O, Future, S, K, F, M, INDEX, QUOTA, LIVE>(
                row, value, ledger, budget, carrier, maker, app, timer, mode,
            )
        }
    }
}

impl<'slot, 'brand, 'd, Flat, ID, Case>
    Streams<'slot, 'brand, 'd, Flat, ID, Case, &'slot mut Flat::Quotas>
where
    ID: Identity + 'd,
    Flat: Storage<'d>,
{
    pub(in crate::server) fn reset<F, M>(
        self,
        carrier: &mut Connection<'d, F>,
        key: stream::Key,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions>,
    {
        let call = identify(self.connection, key);
        response::raw::retire::<_, _, _, _, true, false>(
            carrier,
            self.connection,
            key,
            mode,
            code,
        );
        if let Some(task) = self.table.take_stream(self.index, key) {
            unsafe { task.cancel::<Flat, M>(self.scope, self.quota, call, mode) };
        }
        call.retire(mode, life::Outcome::Rejected);
    }
}
