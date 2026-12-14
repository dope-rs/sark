use crate::server::response::opening::Opening;
use crate::server::task::Phase;
use crate::{
    conn::{DataBlock, Install, event},
    frame::numbers::{self, ErrorCode},
    server::{
        RoutedInput, Selected, Target, Vacant,
        lane::Plan,
        response,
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
    schedule::{
        clock::timer::Timer,
        ready::{self, node::owner},
    },
};
use dope::manifold::network::listener::conn;
use o3::{
    depot::{array::Index, map::keyed::exact},
    mem::Return,
};
use sark_core::{
    body::{self, admit, credit, flow},
    decode,
    http::field::metadata::section::rules,
    life::{self, Mode as _},
    manifold::{
        deadline::{control::Transitions, timeline::Transition},
        schedule::ControlTurn,
        stream::Boundary,
        task::{
            Body, Charge, Handler, Quota, Storage, StreamSlot,
            entry::{self, Install as _, Record},
        },
    },
    request::Id,
    route,
};
use std::{convert::Infallible, task::Poll};

pub struct Streams<'slot, 'd, P, ID: Identity + 'd, Case, Q>
where
    P: entry::Scope<'d, Target = Target<'d, ID>>,
{
    pub scope: P,
    pub table: &'slot mut registry::Table,
    pub index: &'slot mut exact::Table<crate::Key, P::Task>,
    pub quota: Q,
    pub connection: conn::Id<'d, ID>,
    pub key: crate::Key,
    pub parent: ready::Target<'d>,
    pub tag: Case,
}

impl<'slot, 'd, P, ID, Case, S, const N: usize> StreamSlot<S>
    for Streams<'slot, 'd, P, ID, Case, [&'slot mut u32; N]>
where
    ID: Identity + 'd,
    P: entry::Scope<'d, Target = Target<'d, ID>, Value: From<Body<Case, S>>>,
{
    type Owner = Result<
        Option<(
            <P::Record as Record<true>>::Attached,
            registry::Entry<'slot, P::Task>,
            Quota<'slot, N>,
        )>,
        Install,
    >;

    fn insert(self, source: Option<S>) -> Self::Owner {
        let Some(source) = source else {
            return Ok(None);
        };
        let binding = self
            .table
            .vacant(self.index, self.key)
            .map_err(Install::Binding)?;
        let quota = Quota::available(self.quota).ok_or(Install::Quota)?;
        let admitted = self
            .scope
            .into_admit(owner::Owner::from(self.connection), self.parent)
            .map_err(Install::Entry)?;
        let target = binding.target();
        let (id, state) = admitted.install(
            P::Value::from(Body {
                tag: self.tag,
                stream: source,
            }),
            target,
        );
        let binding = binding.insert(id);
        let state = state.idle();
        Ok(Some((state, binding, quota.charge())))
    }
}

impl<'slot, 'd, P, ID, Case, const TOTAL: usize>
    Streams<'slot, 'd, P, ID, Case, &'slot mut [u32; TOTAL]>
where
    ID: Identity + 'd,
    P: entry::Scope<'d, Target = Target<'d, ID>, Value: Storage<Quotas = [u32; TOTAL]>>,
{
    pub fn finished<
        'row,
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
        const CASE: usize,
    >(
        self,
        row: Vacant<'row, I>,
        mut value: credit::Loan<Product<'d, Q, admit::Finished>, O>,
        ledger: &mut credit::Ledger<'_, O>,
        (carrier, mode): (&mut Connection<'d, F>, &mut M),
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> ControlTurn<DataBlock>
    where
        'd: 'env,
        I: Phase<CASE, credit::Loan<Product<'d, Q, admit::Finished>, O>>,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible>,
        P::Value: From<entry::Future<Case, Future, Id<'d>>>,
        Case: Charge<[u32; TOTAL], QUOTA>,
        K: Copy + FnOnce((Q::Ready, &'env S, Timer<'d>)) -> Future,
        F: rules::Policy,
        M: life::Mode<conn::Id<'d, ID>, crate::Key, Observer: Transitions<crate::Key>>,
    {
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
                row.insert(I::from_end(value))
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
        let denial = 'admit: {
            let Some(quota) = Quota::available(Case::counters(self.quota)) else {
                break 'admit route::Reject::Unavailable;
            };
            let admitted = match self
                .scope
                .into_admit(owner::Owner::from(self.connection), self.parent)
            {
                Ok(admitted) => admitted,
                Err(error) => break 'admit error.reject(),
            };
            let target = binding.target();
            let (id, state) = admitted.install(
                P::Value::from(entry::Future {
                    tag: self.tag,
                    future: (*handler.make)((request, *handler.state, *handler.timer)),
                    id,
                }),
                target,
            );
            Return::return_item(state, ());
            quota.charge();
            binding.insert(id);
            mode.observe(life::Event::TaskAdmitted(call));
            return ControlTurn::idle();
        };
        drop(request);
        drop(binding);
        let code = ErrorCode::CODES.reject(denial);
        reject::close::<_, _, true>(carrier.egress(), call, code, mode);
        ControlTurn::idle()
    }

    pub fn consume<
        'row,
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
        const CASE: usize,
    >(
        self,
        current: RoutedInput<'_, '_, 'row, '_, '_, 'd, I, O, X, WORK_LANES>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        handler: Handler<'_, 'env, 'd, K, S>,
    ) -> ControlTurn<DataBlock>
    where
        [(); DATA]: event::AtMostOne,
        I: super::Reset<'d, O>
            + Opening<CASE, credit::Loan<Product<'d, Q, admit::Open>, O>>
            + Phase<CASE, credit::Loan<Product<'d, Q, admit::Finished>, O>>,
        'd: 'env,
        O: credit::Origin,
        Q: route::Own<'d, Infallible, Infallible>,
        P::Value: From<entry::Future<Case, Future, Id<'d>>>,
        Case: Charge<[u32; TOTAL], QUOTA>,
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
                let mut receiver = row.get_mut().open_mut().body();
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
                                ErrorCode::CODES.body(&error)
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
                    opened::<ID, I, P, Case, Q::Codec, _, _, _>(
                        row, progress, ledger, carrier, self, mode,
                    );
                    return ControlTurn::idle();
                }
            }
            let (value, row) = row.take();
            let (id, fields, value) = value.into_open().into_parts();
            match value.try_close() {
                Ok(value) => {
                    return self
                        .finished::<I, Q, O, Future, S, K, X::Fields, X::Mode, QUOTA, CASE>(
                            row,
                            value.product(id, fields),
                            ledger,
                            (carrier, mode),
                            handler,
                        );
                }
                Err(rejected) => {
                    let (value, error) = rejected.into_parts();
                    mode.diagnostic(&error);
                    drop(fields);
                    (value.release(), ErrorCode::CODES.body(&error))
                }
            }
        };
        let code = super::release_request(release, ledger, call, mode, code);
        self.reset(carrier, key, code, mode);
        ControlTurn::idle()
    }
}

impl<'slot, 'd, P, ID, Case>
    Streams<'slot, 'd, P, ID, Case, &'slot mut <P::Value as Storage>::Quotas>
where
    ID: Identity + 'd,
    P: entry::Scope<'d, Target = Target<'d, ID>, Value: Storage>,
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
            task.cancel(self.scope, self.quota, call, mode);
        }
        call.retire(mode, life::Outcome::Rejected);
    }
}
