use std::{ops, pin, ptr};

use dope::{
    core::{
        BranchError,
        driver::{route::Identity, schedule::app},
    },
    manifold::network::listener::conn::Id,
};
use o3::buffer::{self, hold, resident};
use sark_core::{
    duplex::{
        input::{Feed, Work},
        machine,
    },
    life::{self, exchange, owners},
    manifold::{
        schedule,
        stream::Boundary,
        task::{
            app::Runtime,
            response::{Access, Completion, State},
        },
    },
};
use sark_http::{
    field::metadata::section::rules,
    owner::{self, cause},
};

use crate::{
    conn::{
        self,
        machine::{
            Connection,
            streams::{self, Flow},
        },
    },
    frame::numbers,
    server::{
        self,
        response::{Count, Encoder, Head, Pending},
        state,
        task::{
            response::{Response, input, raw},
            *,
        },
    },
    stream,
};

pub(in crate::server::task) struct Driver<
    'a,
    'd,
    ID: Identity,
    R: Runtime<'d>,
    M,
    F: rules::Policy,
    P,
> {
    pub(in crate::server::task) router: pin::Pin<&'a mut R>,
    pub(in crate::server::task) tasks: &'a mut registry::Table<'d, ID, R::Task>,
    pub(in crate::server::task) index: &'a mut registry::Index,
    pub(in crate::server::task) connection_id: Id<'d, ID>,
    pub(in crate::server::task) connection:
        &'a mut Connection<crate::ServerRole, F, resident::Shared<'d>>,
    pub(in crate::server::task) limits: server::Config,
    pub(in crate::server::task) work: app::Work<'a, 'd>,
    pub(in crate::server::task) mode: &'a mut M,
    pub(in crate::server::task) report: &'a mut P,
}

impl<'d, ID: Identity + 'd, R, M, F, P> Driver<'_, 'd, ID, R, M, F, P>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    M: state::Transitions<Id<'d, ID>>,
    F: rules::Policy,
    P: crate::server::app::Response<Id<'d, ID>>,
{
    pub(super) fn error(&mut self, stream: stream::Key, cause: conn::Error) -> numbers::ErrorCode {
        server::runtime::app::response(
            self.mode,
            identify(self.connection_id, stream),
            &cause,
            self.report,
        );
        cause.code()
    }

    fn release_task(&mut self, stream: stream::Key) -> bool {
        let Some((_, task, unreported)) = self.tasks.take_stream(self.index, stream) else {
            return false;
        };
        Runtime::cancel(self.router.as_mut(), task);
        unreported
    }

    fn finish(&mut self, stream: stream::Key, outcome: life::Outcome) {
        identify(self.connection_id, stream).retire(self.mode, outcome);
    }

    fn resume(&mut self, stream: stream::Key) -> Result<(), numbers::ErrorCode> {
        let Some(task) = self.tasks.get(self.index, stream) else {
            return Err(numbers::ErrorCode::InternalError);
        };
        match Runtime::resume(self.router.as_mut(), task) {
            Access::Ready(()) => Ok(()),
            Access::Absent | Access::Active => Err(numbers::ErrorCode::InternalError),
        }
    }

    fn drive_body(
        &mut self,
        stream: stream::Key,
        pending: &mut Pending<'d>,
        state: &State,
    ) -> Result<schedule::Turn<conn::DataBlock>, numbers::ErrorCode> {
        let end = match state {
            State::Complete(_) => Boundary::End,
            State::Streaming => Boundary::More,
        };
        let mut owner = owners::Sink::new(&mut *self.mode, self.connection_id);
        let turn = pending
            .turn_seen(self.connection, stream, end, &mut owner)
            .map_err(|error| self.error(stream, error))?;
        if matches!(state, State::Streaming) && matches!(turn, schedule::Turn::Complete) {
            self.resume(stream)?;
            return Ok(schedule::Turn::Idle);
        }
        Ok(turn)
    }

    fn drive_duplex(
        &mut self,
        stream: stream::Key,
        input: &mut input::Input<'d, R::Duplex>,
    ) -> Result<schedule::Turn<conn::DataBlock>, numbers::ErrorCode> {
        let mut bytes = [];
        let mut output = o3::buffer::write::Slice::new(&mut bytes);
        let (prepared, feed) = input.prepare(output.stage(), &mut Vec::new());
        let step = match prepared {
            Ok(None) => machine::Transaction::Idle,
            Err(error) => machine::Transaction::Violation(error),
            Ok(Some(emission)) => {
            let (payload, end) = emission.into_parts();
            match payload {
                machine::Payload::Present { output, permit } => {
                    let boundary = match (end, output.is_single()) {
                        (machine::End::Open, _)
                        | (machine::End::FinishOutput | machine::End::FinishSession, false) => {
                            Boundary::More
                        }
                        (machine::End::FinishOutput | machine::End::FinishSession, true) => {
                            Boundary::End
                        }
                    };
                    let held = buffer::Residency::resident(output.front());
                    match self.connection.streams().retained().try_chunk(
                        stream,
                        output,
                        boundary,
                        streams::Limit::QUANTUM,
                    ) {
                        Ok(Flow::Blocked(block, rest)) => {
                            permit.pending(rest, schedule::Turn::Blocked(block))
                        }
                        Ok(Flow::Sent { bytes, rest }) => {
                            if bytes != numbers::Length::ZERO {
                                self.acquire_out(stream, bytes.into_usize(), held);
                            }
                            match rest.into_nonempty() {
                                Some(rest) => permit.pending(rest, schedule::Turn::Progress),
                                None => machine::Transaction::Committed { receipt: schedule::Turn::Progress, after: permit.commit() },
                            }
                        }
                        Err((error, rest)) => machine::Transaction::Rejected(permit.returned(self.error(stream, error), rest)),
                    }
                }
                machine::Payload::Vacant(permit) => match end {
                    machine::End::Open => machine::Transaction::Committed { receipt: schedule::Turn::Progress, after: permit.commit() },
                    machine::End::FinishOutput | machine::End::FinishSession => {
                        match self.connection.streams().try_to(
                            stream,
                            &[],
                            &[],
                            Boundary::End,
                            streams::Limit::QUANTUM,
                        ) {
                            Ok(conn::DataOutcome::Sent(_) | conn::DataOutcome::Ended) => {
                                machine::Transaction::Committed { receipt: schedule::Turn::Progress, after: permit.commit() }
                            }
                            Ok(conn::DataOutcome::Blocked(block)) => {
                                permit.blocked(schedule::Turn::Blocked(block))
                            }
                            Err(error) => machine::Transaction::Rejected(permit.reject(self.error(stream, error))),
                        }
                    }
                },
            }
            }
        };
        match feed {
            Feed::Idle | Feed::Consumed(()) => {}
        }
        match step {
            machine::Transaction::Idle => Ok(schedule::Turn::Idle),
            machine::Transaction::Pending { receipt } => Ok(receipt),
            machine::Transaction::Rejected(error) => Err(error),
            machine::Transaction::Violation(
                machine::Violation::OutputAfterFinish | machine::Violation::PrefixPending,
            ) => Err(numbers::ErrorCode::InternalError),
            machine::Transaction::Committed {
                after: machine::After::Finished,
                ..
            } => Ok(schedule::Turn::Complete),
            machine::Transaction::Committed {
                after: machine::After::Turn,
                ..
            } => Ok(schedule::Turn::Progress),
            machine::Transaction::Committed {
                after: machine::After::Idle,
                ..
            } => match input.work() {
                Work::Idle => Ok(schedule::Turn::Idle),
                Work::Ready => Ok(schedule::Turn::Progress),
            },
        }
    }

    pub(super) fn acquire_out(&mut self, stream: stream::Key, written: usize, held: usize) {
        if M::ENABLED && written != 0 {
            owners::Projection::new(self.mode).apply(owner::Effect::new(
                identify(self.connection_id, stream),
                hold::Charge::from_owner(written, held),
                owner::Change::StagingAcquired(cause::Acquire::StreamChunk),
            ));
        }
    }



    pub(super) fn status<const RETRY: bool>(
        &mut self,
        mut vacant: response::Vacancy<'_, 'd, R::Prepared, R::Duplex, R::Fixed>,
        stream: stream::Key,
        status: sark_http::payload::response::status::Code,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let ready = {
            let target = unsafe { crate::server::response::raw::destination(&mut vacant) };
            let writer = Encoder::<_, _, M, _, _, Id<'d, ID>>::new(
                self.connection, stream, target,
                State::Complete(life::Outcome::Rejected), Count::Pending, (), (),
            );
            match writer.status(status, Boundary::End) {
                Ok((staged, head)) => {
                    let entry = vacant.insert(Response::Head(head.into_inner()));
                    std::mem::forget(staged);
                    Ok(entry)
                }
                Err(error) if RETRY && error.is_pressure() => {
                    return schedule::ControlTurn::blocked(conn::DataBlock::Egress)
                        .apply(vacant.insert(Response::Status(status)));
                }
                Err(error) => Err(error),
            }
        };
        match ready {
            Ok(mut entry) => {
                let place = ptr::NonNull::from(entry.get_mut());
                let head = unsafe { crate::server::response::raw::head_ptr(place) };
                unsafe { self.head::<false, false>(entry, place, head) }
            }
            Err(error) => self.removed(stream, BranchError::First(error)),
        }
    }

    pub(super) fn removed(
        &mut self,
        stream: stream::Key,
        error: BranchError<conn::Error, numbers::ErrorCode>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let error = match error {
            BranchError::First(error) => self.error(stream, error),
            BranchError::Second(code) => code,
        };
        self.reject(identify(self.connection_id, stream), error);
        schedule::ControlTurn::idle()
    }

    pub(super) fn failed(
        &mut self,
        slot: response::Entry<'_, 'd, R::Prepared, R::Duplex, R::Fixed>,
        error: numbers::ErrorCode,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let stream = slot.key();
        response::discard(
            slot.into_owner(), self.connection, identify(self.connection_id, stream),
            self.mode, cause::Staging::Reset,
        );
        self.reject(identify(self.connection_id, stream), error);
        schedule::ControlTurn::idle()
    }

    fn reject(
        &mut self,
        exchange: exchange::Id<Id<'d, ID>, stream::Key>,
        error: numbers::ErrorCode,
    ) {
        if self.release_task(exchange.stream()) {
            self.mode.observe(life::Event::TaskCancelled(exchange));
        }
        if let Some(write) = self.connection.streams().retire(exchange.stream(), error) {
            release_retired(
                self.mode,
                exchange.connection(),
                write,
                cause::Staging::Reset,
            );
        }
        exchange.retire(self.mode, life::Outcome::Rejected);
    }

    fn body(
        &mut self,
        slot: response::Entry<'_, 'd, R::Prepared, R::Duplex, R::Fixed>,
        pending: ptr::NonNull<Pending<'d>>,
        state: ptr::NonNull<State>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let stream = slot.key();
        // The caller selected these disjoint fields of this exact resident Body.
        let (pending, state) = unsafe { (&mut *pending.as_ptr(), &*state.as_ptr()) };
        let complete = match state {
            State::Complete(outcome) => Some(*outcome),
            State::Streaming => None,
        };
        match self.drive_body(stream, pending, state) {
            Ok(schedule::Turn::Complete) => {
                slot.discard();
                if let Some(outcome) = complete { self.finish(stream, outcome); }
                schedule::ControlTurn::fused(schedule::Turn::Complete, schedule::WorkClass::Data)
            }
            Ok(schedule::Turn::Idle) => {
                slot.discard();
                schedule::ControlTurn::fused(schedule::Turn::Idle, schedule::WorkClass::Data)
            }
            Ok(turn) => schedule::ControlTurn::fused(turn, schedule::WorkClass::Data).apply(slot),
            Err(error) => self.failed(slot, error),
        }
    }

    unsafe fn head<const FRESH: bool, const TASK: bool>(
        &mut self,
        slot: response::Entry<'_, 'd, R::Prepared, R::Duplex, R::Fixed>,
        place: ptr::NonNull<Resident<'d, R>>,
        mut head: ptr::NonNull<Head<'d>>,
    ) -> schedule::ControlTurn<conn::DataBlock> {
        let stream = slot.key();
        let progress = match self.connection.streams().headers().try_commit(stream) {
            Ok(progress) => progress,
            Err(error) => {
                // A failed initial/deferred commit releases the body before staged headers.
                slot.discard();
                if FRESH { self.connection.streams().headers().discard(stream); }
                return self.removed(stream, BranchError::First(error));
            }
        };
        let current = unsafe { head.as_mut() };
        if TASK && matches!(current.state, State::Complete(_)) {
            self.release_task(stream);
        }
        if let ops::ControlFlow::Break(_) = progress {
            return schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(slot);
        }
        current.observe(self.mode, identify(self.connection_id, stream));
        if !current.pending.is_empty() {
            let pending = ptr::NonNull::from(&mut current.pending);
            let state = ptr::NonNull::from(&mut current.state);
            // Head and Body share their exact Pending/State prefix; no owner moves.
            unsafe { raw::body(place) };
            return self.body(slot, pending, state);
        }
        let settled = matches!(current.count, Count::Settled);
        match current.state {
            State::Streaming => match self.resume(stream) {
                Ok(()) => {
                    slot.discard();
                    schedule::ControlTurn::idle()
                }
                Err(error) => self.failed(slot, error),
            },
            State::Complete(outcome) => {
                self.finish(stream, outcome);
                slot.discard();
                if settled {
                    schedule::ControlTurn::idle()
                } else {
                    schedule::ControlTurn::complete()
                }
            }
        }
    }
}

impl<'a, 'd, ID: Identity + 'd, R, M, F, P> schedule::Driver<Resident<'d, R>>
    for Driver<'a, 'd, ID, R, M, F, P>
where
    R: Runtime<'d, Target = Target<'d, ID>>,
    M: state::Transitions<Id<'d, ID>>,
    F: rules::Policy,
    P: crate::server::app::Response<Id<'d, ID>>,
{
    type Key = stream::Key;
    type Block = conn::DataBlock;
    type Permit = app::Permit<'a, 'd>;

    fn permit(&mut self) -> Option<Self::Permit> {
        if self.connection.output().len() >= self.limits.max_outbound_bytes {
            return None;
        }
        self.work.permit()
    }

    fn turn(
        &mut self,
        _: Self::Permit,
        mut slot: schedule::Entry<'_, stream::Key, Resident<'d, R>>,
        _: schedule::WorkClass,
    ) -> schedule::ControlTurn<Self::Block> {
        use sark_http::owner::handoff;

        let stream = slot.key();
        let place = ptr::NonNull::from(slot.get_mut());
        // The admitted Entry keeps the whole table loan while this one variant is selected.
        match unsafe { &mut *place.as_ptr() } {
            Response::Status(_) | Response::Sync(_) | Response::Fixed { .. } |
            Response::Task | Response::DuplexOpen { .. }
                if !self.connection.streams().headers().is_ready() =>
            {
                schedule::ControlTurn::blocked(conn::DataBlock::Egress).apply(slot)
            }
            Response::End => {
                let result = self.connection.streams().try_to(
                    stream, &[], &[], Boundary::End, streams::Limit::QUANTUM,
                );
                match result {
                    Ok(conn::DataOutcome::Blocked(block)) =>
                        schedule::ControlTurn::blocked(block).apply(slot),
                    Ok(conn::DataOutcome::Sent(_) | conn::DataOutcome::Ended) => {
                        self.finish(stream, life::Outcome::Completed);
                        slot.discard();
                        schedule::ControlTurn::complete()
                    }
                    Err(error) => {
                        slot.discard();
                        self.removed(stream, BranchError::First(error))
                    }
                }
            }
            Response::Status(status) => {
                let status = *status;
                self.status::<true>(slot.into_uninit(), stream, status)
            }
            Response::Sync(request) => {
                let request = ptr::NonNull::from(request);
                let mut vacant = slot.into_uninit();
                // Queue/key retirement preceded taking this sole request owner.
                let request = unsafe { request.as_ptr().read() };
                let ready = {
                    let target = unsafe { crate::server::response::raw::destination(&mut vacant) };
                    let encoder = Encoder::<_, _, M, _, _, Id<'d, ID>>::new(
                        self.connection, stream, target,
                        State::Complete(life::Outcome::Completed), Count::Pending, (), (),
                    );
                    match self.router.as_ref().get_ref().try_dispatch(request, encoder) {
                        Ok((staged, head)) => {
                            let entry = vacant.insert(Response::Head(head.into_inner()));
                            std::mem::forget(staged);
                            Ok(entry)
                        }
                        Err(error) => Err(error),
                    }
                };
                match ready {
                    Ok(mut entry) => {
                        let place = ptr::NonNull::from(entry.get_mut());
                        let head = unsafe { crate::server::response::raw::head_ptr(place) };
                        unsafe { self.head::<true, false>(entry, place, head) }
                    }
                    Err((error, failed)) => self.removed(failed, error),
                }
            }
            Response::Fixed { id, output } => {
                let id = *id;
                let output = ptr::NonNull::from(output);
                let mut vacant = slot.into_uninit();
                let output = unsafe { output.as_ptr().read() };
                let ready = {
                    let target = unsafe { crate::server::response::raw::destination(&mut vacant) };
                    let encoder = Encoder::<_, _, M, _, _, Id<'d, ID>>::new(
                        self.connection, stream, target,
                        State::Complete(life::Outcome::Completed), Count::Pending,
                        handoff::Slot::ready(Some(id)), (),
                    );
                    let (done, outcome) = output.consume(encoder);
                    match done {
                        Ok(crate::server::response::Done::Ready { staged, mut head, source: () }) => {
                            head.get_mut().state = State::Complete(outcome);
                            let entry = vacant.insert(Response::Head(head.into_inner()));
                            std::mem::forget(staged);
                            Ok(entry)
                        }
                        Ok(crate::server::response::Done::Head { selected, .. }) |
                        Ok(crate::server::response::Done::Body { selected, .. }) => match selected {},
                        Err(error) => Err(error),
                    }
                };
                match ready {
                    Ok(mut entry) => {
                        let place = ptr::NonNull::from(entry.get_mut());
                        let head = unsafe { crate::server::response::raw::head_ptr(place) };
                        unsafe { self.head::<true, false>(entry, place, head) }
                    }
                    Err((error, failed)) => self.removed(failed, BranchError::First(error)),
                }
            }
            Response::Task => {
                let Some(task) = self.tasks.get(self.index, stream) else {
                    slot.discard();
                    return self.removed(stream, BranchError::Second(numbers::ErrorCode::InternalError));
                };
                let mut vacant = slot.into_uninit();
                let ready = {
                    let target = unsafe { crate::server::response::raw::destination(&mut vacant) };
                    let encoder = Encoder::<_, _, M, _, _, Id<'d, ID>>::new(
                        self.connection, stream, target,
                        State::Complete(life::Outcome::Completed), Count::Pending, (), (),
                    );
                    match Runtime::consume(self.router.as_mut(), task, encoder) {
                        Access::Ready(Ok((staged, head))) => {
                            let entry = vacant.insert(Response::Head(head.into_inner()));
                            std::mem::forget(staged);
                            Ok(entry)
                        }
                        Access::Ready(Err((error, failed))) => Err((BranchError::First(error), failed)),
                        Access::Absent | Access::Active =>
                            Err((BranchError::Second(numbers::ErrorCode::InternalError), stream)),
                    }
                };
                match ready {
                    Ok(mut entry) => {
                        // The producer restored its Body/End before returning this Done.
                        let place = ptr::NonNull::from(entry.get_mut());
                        let head = unsafe { crate::server::response::raw::head_ptr(place) };
                        unsafe { self.head::<true, true>(entry, place, head) }
                    }
                    Err((error, failed)) => self.removed(failed, error),
                }
            }
            Response::Head(head) =>
                unsafe { self.head::<false, false>(slot, place, ptr::NonNull::from(head)) },
            Response::Body { pending, state } =>
                self.body(slot, ptr::NonNull::from(pending), ptr::NonNull::from(state)),
            Response::DuplexOpen { request } => {
                let request = ptr::NonNull::from(request);
                let vacant = slot.into_uninit();
                let request = unsafe { request.as_ptr().read() };
                self.open(vacant, stream, request)
            }
            Response::DuplexHead { .. } => self.resume_open(slot),
            Response::Duplex { input } => {
                let turn = self.drive_duplex(stream, input);
                match turn {
                    Ok(schedule::Turn::Complete) => {
                        slot.discard();
                        self.connection.release_duplex(stream);
                        self.finish(stream, life::Outcome::Completed);
                        schedule::ControlTurn::fused(schedule::Turn::Complete, schedule::WorkClass::Data)
                    }
                    Ok(turn) =>
                        schedule::ControlTurn::fused(turn, schedule::WorkClass::Data).apply(slot),
                    Err(error) => self.failed(slot, error),
                }
            }
        }
    }
}
