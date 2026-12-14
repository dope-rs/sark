use crate::server::response::opening::Opening;
use crate::{
    block::Plan,
    conn::{
        event,
        machine::streams,
        registry::record::{Claim, Duplex},
    },
    frame::numbers::ErrorCode,
    server::{
        Buffered, RoutedInput, Selected, lane, response,
        response::guard::Selection,
        task::{
            Admitted, BufferedEnd, Connection, Guarded, Phase, Resources, identify,
            input::{guard::check, reject::close},
        },
    },
};
use o3::mem::slot;
use sark_core::{
    body::{admit, credit, flow},
    http::{field::metadata::section::rules, method::Method, payload::response::status::Code},
    life::{self, Mode as _},
    manifold::{
        deadline::{control::Transitions, timeline::Transition},
        schedule::{ControlTurn, WorkClass},
        stream::Boundary,
        task::response::State,
    },
    request,
    route::{self, guard},
};
use std::{mem, ops::ControlFlow};

pub trait Incoming<'d>: Sized {
    type BodyState;
    fn status(code: Code) -> Self;
    fn head(head: response::Head<'d>) -> Self;
    fn head_mut(&mut self) -> &mut response::Head<'d>;
    fn body(pending: response::Pending<'d>, state: State) -> Self;
    fn body_mut(&mut self) -> (&mut response::Pending<'d>, &Self::BodyState);
    fn state(value: &Self::BodyState) -> State;

    fn release<I, C: Copy, M: life::Mode<C, crate::Key>, const LOCAL: bool, const CLOSED: bool>(
        mut out: streams::Egress<'_, 'd, Plan>,
        (input, claim): (I, Option<Claim<Duplex>>),
        owner: C,
        key: crate::Key,
        mode: &mut M,
        code: ErrorCode,
        head: bool,
    ) {
        response::retire::<_, _, LOCAL, CLOSED>(out.borrow(), owner, key, mode, code);
        if head && !LOCAL && !CLOSED {
            let _ = out.discard(key);
        }
        drop(input);
        if let Some(claim) = claim {
            streams::unhold(out, claim);
        }
    }
    fn receive<
        O,
        X,
        C,
        H,
        End,
        const N: usize,
        const TASK: bool,
        const DATA: usize,
        const CASE: usize,
    >(
        current: RoutedInput<'_, '_, '_, '_, '_, 'd, Self, O, X, N>,
        mut data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
    ) where
        [(); DATA]: event::AtMostOne,
        Self: super::Reset<'d, O>,
        O: credit::Origin,
        C: flow::Buffer<'d>,
        Self: Opening<CASE, credit::Loan<Buffered<'d, H, C>, O>> + Phase<CASE, End>,
        End: BufferedEnd<'d, H, C, O>,
        X: lane::Plan<'d>,
    {
        let super::Input {
            row: mut selected,
            ledger,
            native: carrier,
            turn,
        } = current;
        let key = selected.key();
        let call = identify(turn.owner, key);
        let mode = &mut *turn.mode;
        let limits = turn.limits;
        if DATA != 0 {
            super::progress(call, boundary, mode);
        }
        let (release, code) = 'receive: {
            let mut evidence = mode.body(call);
            if DATA != 0 {
                let mut receiver = selected.get_mut().open_mut().body();
                for data in &mut data {
                    let max = receiver.bound();
                    let joined = flow::Receiver::join(
                        &mut receiver,
                        ledger,
                        &mut evidence,
                        data.take_source(),
                        carrier.ingress().root(),
                        limits.request(max),
                        limits.connection(),
                    );
                    if let Err(error) = joined {
                        drop(evidence);
                        let code = match error.discard() {
                            flow::PushError::Body(error) => {
                                if TASK {
                                    mode.diagnostic(&error);
                                }
                                ErrorCode::CODES.body(&error)
                            }
                            flow::PushError::Codec(rejected) => {
                                if TASK {
                                    mode.diagnostic(rejected.error());
                                }
                                ErrorCode::CODES.reject(flow::Failure::reject(rejected.error()))
                            }
                        };
                        break 'receive (super::Reset::release(selected.remove()), code);
                    }
                }
                if matches!(boundary, Boundary::More) {
                    return;
                }
            }
            let current = mem::replace(selected.get_mut(), Self::status(Code::BAD_REQUEST));
            let ((), head, body) = current.into_open().into_parts();
            let body = match body.try_buffered() {
                Ok(body) => body,
                Err(rejected) => {
                    let (body, error) = rejected.into_parts();
                    drop(evidence);
                    if TASK {
                        mode.diagnostic(&error);
                    }
                    drop(head);
                    selected.retire();
                    break 'receive (body.release(), ErrorCode::CODES.body(&error));
                }
            };
            *selected.get_mut() = Self::from_end(End::finish(head, body, ledger, &mut evidence));
            drop(evidence);
            drop(data);
            if End::ADMIT || !TASK {
                selected.move_to_back(
                    WorkClass::Control
                        .egress_lane(carrier.protocol().queued() >= limits.max_outbound_bytes),
                );
            }
            if End::ADMIT
                && let Some(observer) = mode.observer()
            {
                Transitions::transition(observer, call.stream(), Transition::ResponseReady);
            }
            return;
        };
        drop(data);
        let code = super::release_request(release, ledger, call, mode, code);
        if TASK {
            close::<_, _, true>(carrier.egress(), call, code, mode);
        } else {
            carrier.egress().cancel(key, code);
        }
    }
    fn finished<O, C: Copy, F, E, M, const N: usize, const TASK: bool, const DATA: usize>(
        input: Selected<'_, Self, N>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        ledger: &mut credit::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        mode: &mut M,
    ) where
        [(); DATA]: event::AtMostOne,
        Self: super::Reset<'d, O>,
        O: credit::Origin,
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
    {
        let key = input.key();
        let call = identify(owner, key);
        let Some(code) = super::discard_finished(input, data, boundary, ledger, call, mode) else {
            return;
        };
        if TASK {
            close::<_, _, true>(carrier.egress(), call, code, mode);
        } else {
            carrier.egress().cancel(key, code);
        }
    }

    fn output<C: Copy, M, const N: usize, const DATA: usize, const OBSERVE: bool>(
        input: Selected<'_, Self, N>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        owner: C,
        mode: &mut M,
    ) where
        [(); DATA]: event::AtMostOne,
        M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
    {
        if OBSERVE && DATA != 0 {
            let call = identify(owner, input.key());
            super::progress(call, boundary, mode);
        }
        for data in data {
            data.discard();
        }
    }

    fn guard_end<'row, Q, G, S, O, X, const CASE: usize>(
        Selection { row, input }: Guarded<'row, 'd, Self, Q, O, admit::Buffered, Q::Body>,
        method: &Method,
        app: &S,
        (ledger, carrier, turn): Resources<'_, '_, '_, 'd, &mut credit::Ledger<'_, O>, X>,
    ) -> (ControlFlow<ErrorCode>, ControlTurn<crate::conn::DataBlock>)
    where
        Self: Phase<CASE, Admitted<'d, Q>>,
        Q: route::Schema,
        Q::Head: request::Read<Q>,
        G: guard::Guard<S>,
        O: credit::Origin,
        X: lane::Plan<'d, Evidence = event::Retirement>,
    {
        let ((), head, body) = input.into_parts();
        let (row, head, (body, ledger)) = match check::<Self, Q, G, S, _, X>(
            row,
            head,
            method,
            app,
            (body, ledger),
            carrier,
            turn,
        ) {
            Ok(accepted) => accepted,
            Err(control) => return (control, ControlTurn::idle()),
        };
        let call = identify(turn.owner, row.key());
        let body = body.admit(ledger, &mut turn.mode.body(call));
        row.insert(Self::from_end(slot::Product {
            tag: (),
            prefix: (),
            head,
            body,
        }))
        .move_to_back(
            WorkClass::Control
                .egress_lane(carrier.protocol().queued() >= turn.limits.max_outbound_bytes),
        );
        if let Some(observer) = turn.mode.observer() {
            Transitions::transition(observer, call.stream(), Transition::ResponseReady);
        }
        (ControlFlow::Continue(()), ControlTurn::idle())
    }
}
