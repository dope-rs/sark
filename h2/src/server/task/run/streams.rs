use crate::{
    conn::{DataBlock, Install, event},
    frame::numbers::{self, ErrorCode},
    server::{
        self, RoutedInput, Selected, Vacant,
        lane::Plan,
        payload, response,
        task::{
            Connection, Product, WORK_LANES, identify,
            input::{admit::opened, reject},
            registry,
            works::BUILD_LANE,
        },
    },
};
use dope::core::driver::{
    route::Identity,
    schedule::{clock::timer::Timer, ready::node::owner},
};
use dope::manifold::network::listener::conn;
use dope_fiber::task::{
    Fiber,
    context::wake,
    storage::Scope,
    storage::fixed,
    storage::fixed::schedule::{entry, queue},
};
use o3::depot::array::Index;
use o3::{
    base::num::Epoch,
    depot::{arena::slab::external, map::keyed::exact},
    mem::Return,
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
    pub index: &'slot mut exact::Table<crate::Key, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
    pub quota: Q,
    pub connection: conn::Id<'d, ID>,
    pub key: crate::Key,
    pub parent: wake::RootWaker<'d>,
    pub tag: Case,
}

impl<'slot, 'brand, 'd, F, ID, Case, S, const N: usize> StreamSlot<S>
    for Streams<'slot, 'brand, 'd, F, ID, Case, [&'slot mut u32; N]>
where
    ID: Identity + 'd,
    Case: entry::Variant<F, Value = Body<Case, S>>,
{
    type Owner = Result<
        Option<(
            entry::Record<'slot, 'd, F, server::Target<'d, ID>>,
            registry::Entry<'slot, fixed::Id<'brand, 'd, ID, external::Key<Epoch>>>,
            Quota<'slot, N>,
        )>,
        Install,
    >;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let Some(source) = source else {
            return Ok(None);
        };
        let binding = match self.table.vacant(self.index, self.key) {
            Ok(binding) => binding,
            Err(error) => {
                drop(source);
                return Err(Install::Binding(error));
            }
        };
        let Some(quota) = Quota::available(self.quota) else {
            drop(source);
            drop(binding);
            return Err(Install::Quota);
        };
        let admitted = match self
            .scope
            .into_admit(owner::Owner::from(self.connection), self.parent)
        {
            Ok(admitted) => admitted,
            Err(error) => {
                drop(source);
                drop(binding);
                return Err(error.into());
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
    pub fn finished<'row, 'env, I, Q, O, Future, S, K, F, M, const QUOTA: usize>(
        self,
        row: Vacant<'row, I>,
        mut value: credit::Loan<Product<'d, Q, admit::Finished>, O>,
        finished: impl FnOnce(credit::Loan<Product<'d, Q, admit::Finished>, O>) -> I,
        ledger: &mut credit::Ledger<'_, O>,
        (carrier, mode): (&mut Connection<'d, F>, &mut M),
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> ControlTurn<DataBlock>
    where
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible>,
        Case: entry::Variant<Flat, Value = entry::Future<Case, Future, Id<'d>>>
            + Charge<[u32; TOTAL], QUOTA>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, crate::Key, Observer: Transitions<crate::Key>>,
    {
        use dope::core::driver::schedule::ready::node::Error;

        let key = row.key();
        let call = identify(self.connection, key);
        let mut evidence = mode.body(call);
        let part = match flow::Codec::step_closed(
            value.body(),
            ledger,
            &mut evidence,
            body::DEFAULT_BUILD_STEP_BUDGET,
        ) {
            Poll::Pending => {
                drop(evidence);
                row.insert(finished(value))
                    .move_to_back(Index::at::<BUILD_LANE>());
                return ControlTurn::idle();
            }
            Poll::Ready(Err(error)) => {
                drop(evidence);
                M::diagnostic(mode, &error);
                let code = ErrorCode::CODES.reject(flow::Failure::reject(&error));
                let code = super::release_request(value.release(), ledger, call, mode, code);
                self.reset(carrier, key, code, mode);
                drop(error);
                return ControlTurn::idle();
            }
            Poll::Ready(Ok(part)) => part,
        };
        let id = value.get().prefix;
        let request = decode::State::request::<Q, _, _, _, _>(value, part, ledger, &mut evidence);
        drop(evidence);
        if let Some(observer) = mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::HandlerStarted);
        }
        let binding = match self.table.vacant(self.index, key) {
            Ok(binding) => binding,
            Err(error) => {
                self.reset(carrier, key, error.code(), mode);
                drop(request);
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
                let (id, state) = admitted.install::<Case>(
                    entry::Future {
                        tag: self.tag,
                        future: (*handler.make)((request, *handler.state, *handler.timer)),
                        id,
                    },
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
                let code = ErrorCode::CODES.reject(route::Reject::from(error));
                reject::close::<_, _, true>(carrier.egress(), call, code, mode);
            }
        }
        ControlTurn::idle()
    }

    pub fn consume<'row, 'env, I, Q, O, Future, S, K, X, const QUOTA: usize, const DATA: usize>(
        self,
        current: RoutedInput<'_, '_, 'row, '_, '_, 'd, I, O, X, WORK_LANES>,
        (borrow, take): (
            impl FnOnce(&mut I) -> &mut credit::Loan<Product<'d, Q, admit::Open>, O>,
            impl FnOnce(I) -> credit::Loan<Product<'d, Q, admit::Open>, O>,
        ),
        finished: impl FnOnce(credit::Loan<Product<'d, Q, admit::Finished>, O>) -> I,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> ControlTurn<DataBlock>
    where
        [(); DATA]: event::AtMostOne,
        I: super::Reset<'d, O>,
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible>,
        Case: entry::Variant<Flat, Value = entry::Future<Case, Future, Id<'d>>>
            + Charge<[u32; TOTAL], QUOTA>,
        Future: Fiber<'d>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        X: Plan<'d, Conn = conn::Id<'d, ID>, Evidence = event::Retirement>,
    {
        let super::Input {
            mut row,
            ledger,
            native: carrier,
            turn,
        } = current;
        let limits = turn.limits;
        let mode = &mut *turn.mode;
        let key = row.key();
        let call = identify(self.connection, key);
        let (release, code) = 'receive: {
            if DATA != 0 {
                super::progress(call, boundary, mode);
                let mut receiver = borrow(row.get_mut()).body();
                let mut evidence = mode.body(call);
                for data in data {
                    let (source, permit) = data.into_parts();
                    let max = receiver.bound();
                    let joined = flow::Receiver::join(
                        &mut receiver,
                        ledger,
                        &mut evidence,
                        source,
                        carrier.ingress().root(),
                        limits.request(max),
                        limits.connection(),
                    );
                    if let Err(error) = joined {
                        let code = match error {
                            flow::PushError::Body(error) => {
                                drop(permit);
                                drop(evidence);
                                mode.diagnostic(&error);
                                payload::Error::Body(error).code()
                            }
                            flow::PushError::Codec(error) => {
                                drop(evidence);
                                mode.diagnostic(error.error());
                                let code =
                                    ErrorCode::CODES.reject(flow::Failure::reject(error.error()));
                                drop(error);
                                drop(permit);
                                code
                            }
                        };
                        break 'receive (super::Reset::release(row.remove()), code);
                    }
                    drop(permit);
                }
                if matches!(boundary, Boundary::More) {
                    let progress = flow::Codec::poll_open(
                        receiver,
                        ledger,
                        &mut evidence,
                        body::DEFAULT_BUILD_STEP_BUDGET,
                    );
                    drop(evidence);
                    opened::<ID, I, Flat, Case, Q::Codec, _, _, _>(
                        row, progress, ledger, carrier, self, mode,
                    );
                    return ControlTurn::idle();
                }
            }
            let (value, row) = row.take();
            let (id, fields, value) = take(value).into_parts();
            match value.try_close() {
                Ok(value) => {
                    return self.finished::<I, Q, O, Future, S, K, X::Fields, X::Mode, QUOTA>(
                        row,
                        value.product(id, fields),
                        finished,
                        ledger,
                        (carrier, mode),
                        handler,
                    );
                }
                Err(rejected) => {
                    let (value, error) = rejected.into_parts();
                    mode.diagnostic(&error);
                    drop(fields);
                    (value.release(), payload::Error::Body(error).code())
                }
            }
        };
        let code = super::release_request(release, ledger, call, mode, code);
        self.reset(carrier, key, code, mode);
        ControlTurn::idle()
    }
}

impl<'slot, 'd, Flat, ID, Case> Streams<'slot, '_, 'd, Flat, ID, Case, &'slot mut Flat::Quotas>
where
    ID: Identity + 'd,
    Flat: Storage<'d>,
{
    pub fn closed<O: credit::Origin, F: rules::Policy, M, const DATA: usize>(
        self,
        input: Selected<'_, impl super::Reset<'d, O>>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::Ledger<'_, O>,
        carrier: &mut Connection<'d, F>,
        mode: &mut M,
    ) where
        [(); DATA]: event::AtMostOne,
        M: life::Mode<conn::Id<'d, ID>, crate::Key, Observer: Transitions<crate::Key>>,
    {
        let call = identify(self.connection, self.key);
        if let Some(code) = super::discard_finished::<_, _, _, _, WORK_LANES, DATA>(
            input, data, boundary, ledger, call, mode,
        ) {
            self.reset(carrier, call.stream(), code, mode);
        }
    }

    pub(in crate::server) fn reset<F, M>(
        self,
        carrier: &mut Connection<'d, F>,
        key: crate::Key,
        code: numbers::ErrorCode,
        mode: &mut M,
    ) where
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, crate::Key, Observer: Transitions<crate::Key>>,
    {
        let call = identify(self.connection, key);
        response::retire::<_, _, true, false>(carrier.egress(), self.connection, key, mode, code);
        if let Some(task) = self.table.take_stream(self.index, key) {
            task.cancel::<Flat, M>(self.scope, self.quota, call, mode);
        }
        call.retire(mode, life::Outcome::Rejected);
    }
}
