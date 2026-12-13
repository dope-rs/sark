use crate::{
    block::Plan,
    conn::{DataBlock, event, machine::streams},
    frame::numbers::ErrorCode,
    server::{
        app::respond,
        lane, response,
        task::{
            WORK_LANES, identify,
            input::{reject, write},
            run,
        },
    },
};
use dope::core::driver::route::Identity;
use dope::manifold::network::listener::conn;
use o3::{
    depot::map::keyed::exact::phase::{Occupied, Vacant},
    mem::{Lease, Return, lease},
};
use sark_core::{
    deadline::control::Transitions,
    life::{self, Mode, owners, session::report::Report},
    manifold::{
        schedule::{ControlTurn, DataTurn, WorkClass},
        stream::Boundary,
        task::response::State,
    },
};
use sark_http::{
    owner::{Change, Effect, cause},
    payload::response::dispatch::{self, route::PolicyOf},
    request::Id,
};
use std::{convert::Infallible, ops::ControlFlow};

struct Retire<'r, I, const N: usize, Stage: super::Finish, T> {
    row: super::Row<'r, I, N, Stage>,
    payload: T,
}

impl<I, const N: usize, Stage: super::Finish, T> Return for Retire<'_, I, N, Stage, T> {
    type Item = ();

    fn return_item(self, (): ()) {
        Stage::retire(self.row, self.payload);
    }
}

pub struct Output<
    'row,
    'd,
    I: run::Incoming<'d>,
    const N: usize,
    Stage: super::Source<'d, I, TAGGED>,
    const HEAD: bool,
    const TAGGED: bool,
    const FROM_HEAD: bool = HEAD,
> {
    lane: Lease<Retire<'row, I, N, Stage, Stage::Local>, lease::Open>,
}

impl<
    'row,
    'd,
    I: run::Incoming<'d>,
    const N: usize,
    Stage: super::Source<'d, I, TAGGED>,
    const HEAD: bool,
    const TAGGED: bool,
    const FROM_HEAD: bool,
> Output<'row, 'd, I, N, Stage, HEAD, TAGGED, FROM_HEAD>
{
    pub(in crate::server::task) fn key(&self) -> crate::Key {
        self.lane.sink().row.key()
    }

    pub(in crate::server) fn retain(self) -> super::Row<'row, I, N, Occupied> {
        let Retire { row, payload } = self.lane.into_parts().0;
        Stage::retain::<N, HEAD, FROM_HEAD>(row, payload)
    }
}

impl<'row, 'd, I: run::Incoming<'d>, const N: usize, const HEAD: bool>
    Output<'row, 'd, I, N, Occupied, HEAD, true>
{
    pub fn selected(row: super::Row<'row, I, N, Occupied>) -> Self {
        Self {
            lane: Lease::open(Retire { row, payload: () }, ()),
        }
    }
}

impl<'row, 'd, I: run::Incoming<'d>, const N: usize, Stage: super::Finish>
    Output<'row, 'd, I, N, Stage, true, false>
{
    pub(in crate::server) fn empty(
        row: super::Row<'row, I, N, Stage>,
        outcome: life::Outcome,
    ) -> Self {
        let head = response::Head::new(State::Complete(outcome), response::Count::Pending);
        Self {
            lane: Lease::open(Retire { row, payload: head }, ()),
        }
    }
}

impl<
    'row,
    'd,
    I: run::Incoming<'d>,
    const N: usize,
    Stage: super::Source<'d, I, TAGGED>,
    const TAGGED: bool,
> Output<'row, 'd, I, N, Stage, true, TAGGED>
{
    pub(in crate::server) fn head(&mut self) -> &mut response::Head<'d> {
        let Retire { row, payload } = self.lane.parts_mut().0;
        Stage::head(row, payload)
    }

    pub(in crate::server) fn into_body(self) -> Output<'row, 'd, I, N, Stage, false, TAGGED, true> {
        Output { lane: self.lane }
    }
}

impl<
    'row,
    'd,
    I: run::Incoming<'d>,
    const N: usize,
    Stage: super::Source<'d, I, TAGGED>,
    const TAGGED: bool,
    const FROM_HEAD: bool,
> Output<'row, 'd, I, N, Stage, false, TAGGED, FROM_HEAD>
{
    pub(in crate::server) fn pending(&mut self) -> &mut response::Pending<'d> {
        let Retire { row, payload } = self.lane.parts_mut().0;
        Stage::pending::<N, FROM_HEAD>(row, payload)
    }

    pub(in crate::server::task) fn discard<C: Copy, M: Mode<C, crate::Key>, const TASK: bool>(
        mut self,
        exchange: &mut run::Exchange<'_, C, M, impl Report<C, crate::Key, crate::conn::Error>>,
        error: &crate::conn::Error,
    ) -> ErrorCode {
        let code = error.code();
        if TASK {
            respond(exchange.mode, exchange.call, error, exchange.report);
        }
        if TASK && M::ENABLED {
            let charge = self.pending().retention();
            drop(self);
            owners::Projection::new(exchange.mode).apply(Effect::new(
                exchange.call,
                charge,
                Change::StagingReleased(cause::Staging::Reset),
            ));
        }
        code
    }
}

impl<'d, I: run::Incoming<'d>, const N: usize> Output<'_, 'd, I, N, Occupied, true, true> {
    pub fn write<E, C: Copy, M, P, T, const TASK: bool>(
        mut self,
        mut carrier: streams::Egress<'_, 'd, Plan>,
        owner: C,
        end: ControlFlow<life::Outcome, T>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<DataBlock>
    where
        E: event::Evidence,
        M: Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
        P: run::Diagnostics<C, M, E, TASK>,
        T: super::End<'d, C>,
    {
        let key = self.key();
        let call = identify(owner, key);
        let end = if TASK {
            match self.head().state {
                State::Complete(outcome) => ControlFlow::Break(outcome),
                State::Streaming => end,
            }
        } else {
            end
        };
        let (writer, progress) = match streams::Writer::waiting(carrier.borrow(), key) {
            Ok(ready) => ready.commit(),
            Err(error) => {
                drop(self);
                let code = error.code();
                let error = report.failure(mode, call, error);
                if let ControlFlow::Continue(task) = end {
                    task.cancel(call, mode);
                }
                reject::close::<_, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::idle();
            }
        };
        write::head::<_, E, _, _, _, _, N, Occupied, true, TASK>(
            self,
            writer,
            progress,
            run::Exchange { call, mode, report },
            end,
        )
    }
}

impl<'d, I: run::Incoming<'d>, const N: usize> Output<'_, 'd, I, N, Occupied, false, true> {
    pub fn write<E, C: Copy, M, P, T, const TASK: bool>(
        mut self,
        mut carrier: streams::Egress<'_, 'd, Plan>,
        owner: C,
        end: ControlFlow<life::Outcome, T>,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<DataBlock>
    where
        E: event::Evidence,
        M: Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
        P: run::Diagnostics<C, M, E, TASK>,
        T: super::End<'d, C>,
    {
        let key = self.key();
        let call = identify(owner, key);
        let mut exchange = run::Exchange { call, mode, report };
        let state = self.lane.parts_mut().0.row.get_mut().body_mut().1;
        let end = match I::state(state) {
            State::Complete(outcome) => ControlFlow::Break(outcome),
            State::Streaming => end,
        };
        let writer = match streams::Writer::new(carrier.borrow(), key) {
            Ok(value) => value,
            Err(error) => {
                let code = self.discard::<_, _, TASK>(&mut exchange, &error);
                let run::Exchange { mode, report, .. } = exchange;
                let error = report.after(call, error);
                if let ControlFlow::Continue(task) = end {
                    task.cancel(call, mode);
                }
                reject::close::<_, _, TASK>(carrier, call, code, mode);
                drop(error);
                return ControlTurn::from_step(DataTurn::Idle, WorkClass::Data);
            }
        };
        write::send::<_, E, _, _, _, _, N, Occupied, true, TASK, false>(
            self, writer, exchange, end, None,
        )
    }
}

impl<'row, 'd, I: run::Incoming<'d>> Output<'row, 'd, I, WORK_LANES, Vacant, true, false> {
    pub fn complete<ID, X, Route, Reply>(
        row: super::Row<'row, I, WORK_LANES, Vacant>,
        id: Id<'d>,
        value: Reply,
        mut carrier: streams::Egress<'_, 'd, Plan>,
        turn: &mut run::Turn<'_, '_, 'd, X>,
    ) -> ControlTurn<DataBlock>
    where
        ID: Identity + 'd,
        X: lane::Plan<'d, Conn = conn::Id<'d, ID>>,
        Route: PolicyOf,
        Reply: dispatch::Emit<'d, 'd, Route, Infallible, Stream = dispatch::Never>,
    {
        use dispatch::Emit;
        use response::encode::Encoder;
        let key = row.key();
        let call = identify(turn.owner, key);
        let mut output = Self::empty(row, life::Outcome::Completed);
        let encoder = Encoder::<_, X::Mode, (), X::Conn, Route>::new(
            (carrier.borrow(), key),
            output.head(),
            Some(id),
            (),
            turn.clock,
            turn.now.into(),
        );
        let (prepared, _) =
            match <Reply as Emit<'d, 'd, Route, Infallible>>::consume(value, encoder) {
                Ok(Ok(parts)) => parts,
                Ok(Err((writer, error))) => {
                    return write::head::<
                        _,
                        event::Retirement,
                        _,
                        _,
                        _,
                        Infallible,
                        WORK_LANES,
                        Vacant,
                        false,
                        true,
                    >(
                        output,
                        writer,
                        Err(error),
                        turn.exchange(call),
                        ControlFlow::Break(life::Outcome::Completed),
                    );
                }
                Err(error) => {
                    drop(output);
                    let code = error.code();
                    respond(turn.mode, call, &error, turn.report);
                    reject::close::<_, _, true>(carrier, call, code, turn.mode);
                    return ControlTurn::idle();
                }
            };
        write::commit::<_, event::Retirement, _, _, _, _, WORK_LANES, Vacant, false, true>(
            output,
            prepared,
            None,
            turn.exchange(call),
            life::Outcome::Completed,
        )
    }
}

impl<'row, 'd, I: run::Incoming<'d>> Output<'row, 'd, I, WORK_LANES, Occupied, false, true> {
    pub fn end<C: Copy, M, P>(
        row: super::Row<'row, I, WORK_LANES, Occupied>,
        mut carrier: streams::Egress<'_, 'd, Plan>,
        owner: C,
        mode: &mut M,
        report: &mut P,
    ) -> ControlTurn<DataBlock>
    where
        M: Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
        P: Report<C, crate::Key, crate::conn::Error>,
    {
        let key = row.key();
        let call = identify(owner, key);
        let mut writer = match streams::Writer::new(carrier.borrow(), key) {
            Ok(writer) => writer,
            Err(error) => {
                row.retire();
                let code = error.code();
                respond(mode, call, &error, report);
                reject::close::<_, _, true>(carrier, call, code, mode);
                return ControlTurn::idle();
            }
        };
        match writer.send_parts(&[], &[], Boundary::End, streams::Limit::QUANTUM) {
            Ok(ControlFlow::Break(block)) => ControlTurn::blocked(block).apply(row),
            Ok(ControlFlow::Continue(_)) => {
                writer.finish();
                call.retire(mode, life::Outcome::Completed);
                row.retire();
                ControlTurn::complete()
            }
            Err(error) => {
                row.retire();
                let code = error.code();
                respond(mode, call, &error, report);
                if let Some(retired) = writer.reset::<event::Retirement>(code) {
                    retired.release(mode, owner, cause::Staging::Reset);
                }
                call.retire(mode, life::Outcome::Rejected);
                ControlTurn::idle()
            }
        }
    }
}
