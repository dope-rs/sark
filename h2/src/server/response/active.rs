use crate::block::Plan;
use crate::{
    conn::{
        event,
        machine::streams,
        registry::record::{Claim, Duplex},
    },
    frame::numbers,
    server::{
        Connection, Selected, response,
        task::{WORK_LANES, input::reject, run},
    },
};
use o3::buffer::{hold, write};
use sark_core::{
    body::flow,
    http::field::metadata::section::rules,
    life::{self, exchange, owners, session::report::Report},
    manifold::{
        deadline::control::Transitions,
        duplex::{self, input, machine::FinishError},
        schedule::{ControlTurn, DataTurn, WorkClass},
        stream::Boundary,
    },
};
use std::ops::ControlFlow;

pub struct DuplexState<S> {
    input: S,
    claim: Claim<Duplex>,
    head: bool,
}

pub trait Held<S> {
    fn held_mut(&mut self) -> &mut DuplexState<S>;
    fn into_held(self) -> DuplexState<S>;
    fn begin(value: DuplexState<S>) -> Self;
}

impl<S> DuplexState<S> {
    pub(super) fn new(input: S, claim: Claim<Duplex>) -> Self {
        Self {
            input,
            claim,
            head: true,
        }
    }

    pub fn into_parts(self) -> (S, Claim<Duplex>, bool) {
        (self.input, self.claim, self.head)
    }

    fn release<I: Held<S>>(row: Selected<'_, I, WORK_LANES>, out: streams::Egress<'_, '_, Plan>) {
        let held = row.remove().into_held();
        drop(held.input);
        streams::unhold(out, held.claim);
    }
}

type Session<'d, D> = input::State<'d, D, event::Buf<'d>>;

impl<'d, D: duplex::Session<'d>> DuplexState<Session<'d, D>> {
    pub fn receive<I, C: Copy, F, M, const DATA: usize>(
        mut row: Selected<'_, I, WORK_LANES>,
        data: [event::DataPayload<'d>; DATA],
        boundary: Boundary,
        carrier: &mut Connection<'d, F>,
        owner: C,
        mode: &mut M,
    ) where
        [(); DATA]: event::AtMostOne,
        I: Held<Session<'d, D>>,
        F: rules::Policy,
        M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
    {
        use duplex::input::PushError;
        let key = row.key();
        let call = exchange::Id::new(owner, key);
        if DATA != 0 {
            run::progress(call, boundary, mode);
        }
        let held = row.get_mut().held_mut();
        let applied = 'applied: {
            let duplex = &mut held.input;
            for data in data {
                if let Err(error) = duplex.push(data, boundary) {
                    let code = match error {
                        PushError::Buffer(rejected) => {
                            let (data, error) = rejected.into_parts();
                            data.discard();
                            numbers::ErrorCode::CODES.reject(flow::Failure::reject(&error))
                        }
                        PushError::Finished(data) => {
                            data.discard();
                            numbers::ErrorCode::ProtocolError
                        }
                    };
                    break 'applied Err(code);
                }
            }
            if DATA == 0
                && let Err(error) = duplex.finish()
            {
                break 'applied Err(finish(error));
            }
            Ok(())
        };
        match applied {
            Ok(()) => {
                if !held.head {
                    let lane = WorkClass::Data.ready_lane();
                    if row.lane() != Some(lane) {
                        row.move_to_back(lane);
                    }
                }
            }
            Err(code) => {
                response::retire::<_, _, true, false>(carrier.egress(), owner, key, mode, code);
                Self::release(row, carrier.egress());
                call.retire(mode, life::Outcome::Rejected);
            }
        }
    }

    pub fn send<I, F, Owner: Copy, M, P>(
        mut row: Selected<'_, I, WORK_LANES>,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: Held<Session<'d, D>>,
        F: rules::Policy,
        M: life::Mode<Owner, crate::Key, Observer: Transitions<crate::Key>>,
        P: Report<Owner, crate::Key, crate::conn::Error>,
    {
        use sark_core::manifold::duplex::{
            input::{Feed, Work},
            machine,
        };
        let key = row.key();
        let held = row.get_mut().held_mut();
        if held.head {
            return Self::head(row, carrier, owner, mode, report);
        }
        let duplex = &mut held.input;
        let step = {
            let mut bytes = [];
            let mut output = write::raw::Slice::new(&mut bytes);
            let (prepared, feed) = duplex.prepare(output.stage(), &mut Vec::new());
            let step = match prepared {
                Ok(None) => machine::Transaction::Idle,
                Err(error) => machine::Transaction::Violation(error),
                Ok(Some(mut emission)) => {
                    let end = emission.end();
                    let boundary = match end {
                        machine::End::Open => Boundary::More,
                        machine::End::FinishOutput | machine::End::FinishSession => Boundary::End,
                    };
                    match streams::duplex(
                        carrier.egress(),
                        key,
                        emission.output(),
                        boundary,
                        &mut owners::Sink::new(mode, owner),
                    ) {
                        Some(result) => match result {
                            Ok(sent) if emission.output().is_some() => emission.pending(
                                sent.blocked
                                    .map_or(ControlFlow::Continue(()), ControlFlow::Break),
                            ),
                            Ok(_) => machine::Transaction::Committed {
                                receipt: ControlFlow::Continue(()),
                                after: emission.commit(),
                            },
                            Err(error) => {
                                let code = response::reported(owner, key, error, mode, report);
                                machine::Transaction::Rejected(emission.reject(code))
                            }
                        },
                        None => match end {
                            machine::End::Open => machine::Transaction::Committed {
                                receipt: ControlFlow::Continue(()),
                                after: emission.commit(),
                            },
                            machine::End::FinishOutput | machine::End::FinishSession => {
                                let result = carrier.egress().try_to(
                                    key,
                                    &[],
                                    &[],
                                    Boundary::End,
                                    streams::Limit::QUANTUM,
                                );
                                match result {
                                    Ok(ControlFlow::Continue(_)) => {
                                        machine::Transaction::Committed {
                                            receipt: ControlFlow::Continue(()),
                                            after: emission.commit(),
                                        }
                                    }
                                    Ok(ControlFlow::Break(block)) => {
                                        emission.pending(ControlFlow::Break(block))
                                    }
                                    Err(error) => {
                                        let code =
                                            response::reported(owner, key, error, mode, report);
                                        machine::Transaction::Rejected(emission.reject(code))
                                    }
                                }
                            }
                        },
                    }
                }
            };
            match feed {
                Feed::Idle | Feed::Consumed(()) => {}
            }
            step
        };
        let code = match step {
            machine::Transaction::Idle => {
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data).apply(row);
            }
            machine::Transaction::Pending {
                receipt: ControlFlow::Break(block),
            } => {
                return ControlTurn::from_step(DataTurn::Blocked(block), WorkClass::Data)
                    .apply(row);
            }
            machine::Transaction::Pending {
                receipt: ControlFlow::Continue(()),
            }
            | machine::Transaction::Committed {
                after: machine::After::Turn,
                ..
            } => {
                return ControlTurn::from_step(
                    DataTurn::Progress(WorkClass::Data),
                    WorkClass::Data,
                )
                .apply(row);
            }
            machine::Transaction::Committed {
                after: machine::After::Idle,
                ..
            } => {
                let step = match duplex.work() {
                    Work::Idle => DataTurn::Idle,
                    Work::Ready => DataTurn::Progress(WorkClass::Data),
                };
                return ControlTurn::from_step(step, WorkClass::Data).apply(row);
            }
            machine::Transaction::Committed {
                after: machine::After::Finished,
                ..
            } => {
                Self::release(row, carrier.egress());
                exchange::Id::new(owner, key).retire(mode, life::Outcome::Completed);
                return ControlTurn::from_step(DataTurn::Complete, WorkClass::Data);
            }
            machine::Transaction::Rejected(code) => code,
            machine::Transaction::Violation(
                machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending,
            ) => numbers::ErrorCode::InternalError,
        };
        Self::release(row, carrier.egress());

        reject::close::<_, _, true>(carrier.egress(), exchange::Id::new(owner, key), code, mode);
        ControlTurn::from_step(DataTurn::Idle, WorkClass::Data)
    }

    pub(super) fn head<I, F, Owner: Copy, M, P>(
        mut row: Selected<'_, I, WORK_LANES>,
        carrier: &mut Connection<'d, F>,
        owner: Owner,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<crate::conn::DataBlock>
    where
        I: Held<Session<'d, D>>,
        F: rules::Policy,
        M: life::Mode<Owner, crate::Key, Observer: Transitions<crate::Key>>,
        P: Report<Owner, crate::Key, crate::conn::Error>,
    {
        let key = row.key();
        let call = exchange::Id::new(owner, key);
        match carrier.egress().try_commit(key) {
            Ok(ControlFlow::Break(_)) => {
                ControlTurn::blocked(crate::conn::DataBlock::Egress).apply(row)
            }
            Ok(ControlFlow::Continue(())) => {
                if M::ENABLED || <M::Observer as Transitions<crate::Key>>::ENABLED {
                    mode.observe(life::Event::ResponseCommitted {
                        exchange: call,
                        body_bytes: 0,
                        charge: hold::Charge::default(),
                        linked: hold::Charge::default(),
                    });
                }
                row.get_mut().held_mut().head = false;
                ControlTurn::from_step(DataTurn::Progress(WorkClass::Data), WorkClass::Data)
                    .apply(row)
            }
            Err(error) => {
                Self::release(row, carrier.egress());
                let code = response::reported(owner, key, error, mode, report);

                reject::close::<_, _, true>(carrier.egress(), call, code, mode);
                ControlTurn::idle()
            }
        }
    }
}

const fn finish(error: FinishError) -> numbers::ErrorCode {
    match error {
        FinishError::Finished | FinishError::Closed => numbers::ErrorCode::ProtocolError,
    }
}

const _: () = {
    assert!(
        size_of::<input::State<'static, duplex::Never, event::Buf<'static>>>()
            <= size_of::<event::Buf<'static>>()
                + size_of::<duplex::machine::Machine<'static, duplex::Never>>()
                + 8
    );
};
