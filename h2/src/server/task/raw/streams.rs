use crate::server::SelectedInput;
use crate::{
    conn::{DataBlock, event},
    frame::numbers::{self, ErrorCode},
    server::{
        self,
        lane::Plan,
        payload, response,
        task::{self, Connection, identify, input::reject, registry, works::BUILD_LANE},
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
use o3::depot::array::Index;
use o3::{
    base::num::Epoch,
    depot::{
        arena::slab::external,
        map::keyed::exact::{self, phase},
        queue::indexed::lanes::entry,
    },
    mem::{Return, slot},
};
use sark_core::{
    body::{self, admit, credit, flow},
    deadline::{control::Transitions, timeline::Transition},
    decode,
    life::{self, Mode as _},
    manifold::{
        schedule::ControlTurn,
        stream::Boundary,
        task::{Body, Charge, Handler, Quota, Storage, response::StreamSlot},
    },
    route,
};
use sark_http::{field::metadata::section::rules, request::Id};
use std::{convert::Infallible, num::NonZero, pin::Pin, task::Poll};

pub struct Streams<'slot, 'brand, 'd, F, ID: Identity + 'd, Case, Q> {
    pub scope: Scope<'brand, Pin<&'slot mut super::Pool<'d, F, ID>>>,
    pub table: &'slot mut registry::Table,
    pub index:
        &'slot mut exact::Table<stream::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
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
            Quota<'slot, N>,
        )>,
        numbers::ErrorCode,
    >;

    fn insert(self, source: Option<S>) -> Self::Owner {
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
        let Some(quota) = Quota::available(self.quota) else {
            drop(source);
            drop(binding);
            return Err(numbers::ErrorCode::RefusedStream);
        };
        let admitted = match self
            .scope
            .into_admit(owner::Owner::from(self.connection), self.parent)
        {
            Ok(admitted) => admitted,
            Err(error) => {
                drop(source);
                drop(binding);
                return Err(ErrorCode::from(route::Reject::from(error)));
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
        let binding = binding.insert(id);
        let state = state.idle();
        Ok(Some((state, binding, quota.charge())))
    }
}

impl<'slot, 'd, Flat, ID, Case, const TOTAL: usize>
    Streams<'slot, '_, 'd, Flat, ID, Case, &'slot mut [u32; TOTAL]>
where
    ID: Identity + 'd,
    Flat: Storage<'d, Quotas = [u32; TOTAL]>,
    Case: Copy,
{
    /// # Safety
    /// The row must own this finished product and the case and quota must identify its future.
    pub unsafe fn finished<
        'row,
        'value,
        'env,
        I,
        Q,
        O,
        Future,
        S,
        K,
        F,
        M,
        const QUOTA: usize,
        Stage: entry::raw::Phase,
    >(
        self,
        row: entry::raw::Slot<'row, stream::Key, I, 9, Stage>,
        mut value: credit::raw::Loan<
            slot::Occupied<'value, task::Product<'d, I, Q, admit::Finished>>,
            O,
        >,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        handler: Handler<'_, 'env, 'd, K, S>,
        mode: &mut M,
    ) -> ControlTurn<DataBlock>
    where
        I: task::raw::Incoming<'d>,
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible>,
        Case: schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>
            + Charge<[u32; TOTAL], QUOTA>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions<stream::Key>>,
    {
        use dope::core::driver::schedule::ready::task::Error;

        let key = row.key();
        let call = identify(self.connection, key);
        let mut evidence = mode.body(call);
        let receiver = decode::raw::Buffered::body(value.reborrow());
        let part = match flow::raw::Codec::step_closed(
            receiver,
            ledger,
            &mut evidence,
            body::DEFAULT_BUILD_STEP_BUDGET,
        ) {
            Poll::Pending => {
                drop(evidence);
                value.into_uninit();
                let mut row = unsafe { row.assume_init() };
                row.move_to_back(Index::at::<BUILD_LANE>());
                return ControlTurn::idle();
            }
            Poll::Ready(Err(error)) => {
                drop(evidence);
                M::diagnostic(mode, &error);
                let code = ErrorCode::from(flow::raw::Failure::reject(&error));
                let code =
                    unsafe { task::raw::release_request(row, value, ledger, call, mode, code) };
                self.reset(carrier, key, code, mode);
                drop(error);
                return ControlTurn::idle();
            }
            Poll::Ready(Ok(part)) => part,
        };
        let id = value.prefix;
        let request = decode::raw::Buffered::request::<Q, _, _>(value, part, ledger, &mut evidence);
        drop(evidence);
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::HandlerStarted);
        }
        let binding = match self.table.vacant(self.index, key) {
            Ok(binding) => binding,
            Err(error) => {
                self.reset(carrier, key, error.code(), mode);
                drop(request);
                row.into_uninit();
                return ControlTurn::idle();
            }
        };
        let admitted = match Quota::available(Case::counters(self.quota)) {
            None => Err(queue::Error::Task(Error::Capacity {
                requested: NonZero::<usize>::MIN,
                available: 0,
            })),
            Some(quota) => self
                .scope
                .into_admit(owner::Owner::from(self.connection), self.parent)
                .map(|admitted| (admitted, quota)),
        };
        match admitted {
            Ok((admitted, quota)) => {
                let target = binding.target();
                let (id, state) = admitted.start(
                    self.tag,
                    *handler.make,
                    (request, *handler.state, *handler.timer),
                    id,
                    target,
                );
                Return::return_item(state, ());
                quota.charge();
                binding.insert(id);
                mode.observe(life::Event::TaskAdmitted(call));
            }
            Err(error) => {
                drop(request);
                drop(binding);
                let code = ErrorCode::from(route::Reject::from(error));
                reject::raw::close::<_, _, true>(carrier.egress(), call, code, mode);
            }
        }
        row.into_uninit();
        ControlTurn::idle()
    }

    /// # Safety
    /// This row must contain the open product; done_tag must identify its finished variant.
    pub unsafe fn consume<
        'row,
        'value,
        'env,
        I,
        Q,
        O,
        Future,
        S,
        K,
        X,
        const QUOTA: usize,
        const DATA: usize,
    >(
        self,
        current: SelectedInput<'_, '_, 'row, 'value, '_, '_, 'd, I, O, X, 9>,
        done_tag: I::Tag,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: task::raw::Incoming<'d>,
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible>,
        Case: schedule::raw::Variant<Flat, Value = schedule::raw::Future<Case, Future, Id<'d>>>
            + Charge<[u32; TOTAL], QUOTA>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
    {
        const {
            assert!(DATA <= 1);
        }
        let super::Input {
            row: mut input,
            ledger,
            native: carrier,
            turn,
        } = current;
        let metadata = input.as_mut_ptr();
        let pointer = unsafe { (*metadata.as_ptr()).as_mut_ptr() };
        let mut value = unsafe { input.project(pointer) }.into_uninit();
        let row = unsafe { metadata.as_ptr().read() };
        let limits = turn.limits;
        let mode = &mut *turn.mode;
        let key = row.key();
        let call = identify(self.connection, key);
        if DATA != 0 {
            super::progress(call, boundary, mode);
        }
        let code = 'receive: {
            let mut evidence = mode.body(call);
            for data in data {
                let (source, permit) = data.into_parts();
                let mut borrowed = value.reborrow();
                let product = borrowed
                    .as_mut_ptr()
                    .cast::<task::Product<'d, I, Q, admit::Open>>();
                let borrowed = unsafe { borrowed.project(product) };
                let max = borrowed.body.bound();
                let joined = unsafe {
                    flow::raw::Receiver::join(
                        &mut decode::raw::Buffered::body(borrowed),
                        ledger,
                        &mut evidence,
                        source,
                        carrier.ingress().root(),
                        limits.request(max),
                        limits.connection(),
                    )
                };
                match joined {
                    Ok(()) => drop(permit),
                    Err(flow::PushError::Body(error)) => {
                        drop(permit);
                        drop(evidence);
                        mode.diagnostic(&error);
                        break 'receive payload::Error::Body(error).code();
                    }
                    Err(flow::PushError::Codec(error)) => {
                        drop(evidence);
                        mode.diagnostic(error.error());
                        let code = ErrorCode::from(flow::raw::Failure::reject(error.error()));
                        drop(error);
                        drop(permit);
                        break 'receive code;
                    }
                }
            }
            if DATA != 0 && matches!(boundary, Boundary::More) {
                let product = value
                    .as_mut_ptr()
                    .cast::<task::Product<'d, I, Q, admit::Open>>();
                let mut value = unsafe { value.project(product) };
                let progress = flow::raw::Codec::poll_open(
                    decode::raw::Buffered::body(value.reborrow()),
                    ledger,
                    &mut evidence,
                    body::DEFAULT_BUILD_STEP_BUDGET,
                );
                drop(evidence);
                unsafe {
                    use crate::server::task::input::admit::raw::opened;
                    opened::<ID, I, Flat, Case, Q::Codec, _, _, _, _, phase::Occupied>(
                        row, value, progress, ledger, carrier, self, mode,
                    )
                };
                return ControlTurn::idle();
            }
            let result =
                unsafe { task::Product::<'d, I, Q, admit::Open>::close(&mut value, done_tag) };
            drop(evidence);
            match result {
                Ok(()) => {
                    let target = value
                        .as_mut_ptr()
                        .cast::<task::Product<'d, I, Q, admit::Finished>>();
                    let value = unsafe { value.project(target) };
                    return unsafe {
                        self.finished::<I, Q, O, Future, S, K, X::Fields, X::Mode, QUOTA, phase::Occupied>(
                            row, value, ledger, carrier, handler, mode,
                        )
                    };
                }
                Err(error) => {
                    mode.diagnostic(&error);
                    payload::Error::Body(error).code()
                }
            }
        };
        let product = value
            .as_mut_ptr()
            .cast::<task::Product<'d, I, Q, admit::Open>>();
        let value = unsafe { value.project(product) };
        let code = unsafe { task::raw::release_request(row, value, ledger, call, mode, code) };
        self.reset(carrier, key, code, mode);
        ControlTurn::idle()
    }
}

impl<'slot, 'd, Flat, ID, Case> Streams<'slot, '_, 'd, Flat, ID, Case, &'slot mut Flat::Quotas>
where
    ID: Identity + 'd,
    Flat: Storage<'d>,
{
    /// # Safety
    /// The selected row must contain the initialized finished request B for this stream.
    pub unsafe fn closed<
        B: body::Release,
        O: credit::Origin,
        F: rules::Policy,
        M,
        const DATA: usize,
    >(
        self,
        input: server::Selected<'_, '_, impl super::Incoming<'d>, O, 9>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::raw::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        mode: &mut M,
    ) where
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions<stream::Key>>,
    {
        let call = identify(self.connection, self.key);
        if let Some(code) = unsafe {
            super::discard_finished::<B, _, _, _, _, 9, DATA>(
                input, data, boundary, ledger, call, mode,
            )
        } {
            self.reset(carrier, call.stream(), code, mode);
        }
    }

    pub(in crate::server) fn reset<F, M>(
        self,
        carrier: &mut Connection<'d, F>,
        key: stream::Key,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, stream::Key, Observer: Transitions<stream::Key>>,
    {
        let call = identify(self.connection, key);
        response::raw::retire::<_, _, true, false>(
            carrier.egress(),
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
