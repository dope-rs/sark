use crate::Key;
use crate::{
    Code, FieldPlan, Retained, message,
    protocol::{request, section::Destination},
    server::{
        BLOCKED, Connection, OUTPUT, SEMANTIC, call, config::Limits, input, output::Headers,
        runtime::state,
    },
};
use o3::depot::queue::{indexed::lanes::Position, pool};
use sark_core::{
    deadline::Book as _,
    manifold::{schedule, stream::Boundary},
};
use sark_h2::{
    conn::{self, event},
    frame::numbers::ErrorCode,
    server::task::works::events,
};
use sark_http::field::metadata::section::{rules::RawSelection, state::decode::Head};

type Entry<'a, 'd, G> = schedule::Occupied<'a, Key, call::State<'d, G>, conn::DataBlock>;

pub(super) struct Row<'a, 'bank, 'd, G: call::Application<'d>> {
    pub(super) io: &'a mut state::Io<'d>,
    pub(super) deadlines: &'a mut state::Deadlines<'d>,
    pub(super) row: Entry<'a, 'd, G>,
    pub(super) position: Position<'a, state::Queues<'bank, 'd>>,
    pub(super) limits: &'a Limits,
}

impl<'bank, 'd, G: call::Application<'d>> Row<'_, 'bank, 'd, G> {
    pub(super) fn clear_row<const CLOSING: bool>(
        io: &mut state::Io<'d>,
        position: &mut Position<'_, state::Queues<'bank, 'd>>,
        row: &mut call::State<'d, G>,
        released: &mut bool,
    ) -> Option<Headers> {
        match row {
            call::State::Input { input, .. } => {
                let (mut data, mut messages) = position.both();
                data.clear();
                io.input_bytes -= input.charge;
                messages.clear();
                if !CLOSING {
                    position.ready().clear(SEMANTIC);
                }
                Some(Headers::Initial)
            }
            call::State::Unary { pending, phase } => {
                io.clear_output(pending, released);
                phase.headers()
            }
            call::State::Stream { pending, phase, .. } => {
                io.clear_output(pending, released);
                if !CLOSING {
                    let ready = position.ready();
                    ready.clear(OUTPUT);
                    ready.clear(BLOCKED);
                }
                phase.headers()
            }
            call::State::Status { phase, .. } => Some(*phase),
        }
    }

    pub(super) fn clear<const EXPIRED: bool, E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
    ) -> Option<Headers> {
        let key = self.row.key();
        if !EXPIRED {
            self.deadlines.cancel(key);
        }
        if native.egress().discard(key).is_continue() {
            self.row.wake_egress();
        }
        let mut released = false;
        let phase = Self::clear_row::<false>(
            self.io,
            &mut self.position,
            self.row.get_mut(),
            &mut released,
        );
        if released {
            self.io.work.released(self.limits.calls.get() as usize);
        }
        phase
    }

    pub(super) fn fail<const EXPIRED: bool, E: event::Evidence>(
        mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        code: Code,
    ) {
        let Some(phase) = self.clear::<EXPIRED, _>(native) else {
            let key = self.row.key();
            self.row.discard();
            native.egress().cancel(key, ErrorCode::InternalError);
            return;
        };
        *self.row.get_mut() = call::State::Status { code, phase };
        self.row.activate(schedule::Activation::control(None));
    }

    pub(super) fn stage(
        &mut self,
        chunk: event::DataPayload<'d>,
        boundary: Boundary,
    ) -> Result<(), Code> {
        let call::State::Input { input, .. } = self.row.get_mut() else {
            return Ok(());
        };
        let limits = self.limits.input();
        let lane = self.position.first();
        if Self::admit(
            input,
            lane,
            &mut self.io.input_bytes,
            chunk,
            boundary,
            limits.stream_wire(),
            limits.wire(),
        )? {
            self.position.ready().set(SEMANTIC);
        }
        Ok(())
    }

    fn admit(
        input: &mut input::Input<'d, G::Trailers>,
        mut lane: pool::Lane<'_, event::DataPayload<'d>>,
        total: &mut usize,
        chunk: event::DataPayload<'d>,
        boundary: Boundary,
        local: usize,
        limit: usize,
    ) -> Result<bool, Code> {
        if matches!(input.boundary, Boundary::End) {
            return Err(Code::Internal);
        }
        if chunk.is_empty() {
            drop(chunk);
            input.boundary = boundary;
            return Ok(matches!(boundary, Boundary::End) || !lane.is_empty());
        }
        let added = chunk.len();
        let charge = input.charge.checked_add(added).ok_or(Code::Internal)?;
        let used = total.checked_add(added).ok_or(Code::Internal)?;
        if charge > local || used > limit {
            return Err(Code::ResourceExhausted);
        }
        let vacant = lane.vacant().ok_or(Code::ResourceExhausted)?;
        vacant.append(chunk);
        input.boundary = boundary;
        input.charge = charge;
        *total = used;
        Ok(true)
    }

    pub(super) fn trailers<E: event::Evidence>(
        mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        raw: Retained,
        boundary: Boundary,
    ) {
        match request::Head::trailers(raw) {
            Err(error) => self.fail::<false, _>(native, error.code()),
            Ok(trailers) => {
                if let call::State::Input { input, .. } = self.row.get_mut()
                    && matches!(boundary, Boundary::End)
                {
                    input.trailers = G::Trailers::from(trailers);
                    input.boundary = Boundary::End;
                    self.position.ready().set(SEMANTIC);
                }
            }
        }
    }

    pub(super) fn step(&mut self) -> Result<input::Turn, Code> {
        let state = self.row.get_mut();
        let call::State::Input { route, input } = state else {
            unreachable!("input")
        };
        let (mut lane, mut messages) = self.position.both();
        let next = match lane.front_mut() {
            Some(mut front) => {
                let chunk = front.get_mut();
                let next = message::Complete::try_next(
                    &mut input.deframer,
                    [&mut *chunk],
                    &self.io.segments,
                );
                if chunk.is_empty() {
                    front.pop();
                }
                next
            }
            None => Ok(None),
        };
        let next = match next {
            Ok(next) => next,
            Err(error) => return Err(error.code()),
        };
        if let Some(frame) = next {
            let frame = match frame {
                Ok(frame) => frame.take(),
                Err(_) => return Err(Code::Internal),
            };
            let vacant = messages.vacant().ok_or(Code::ResourceExhausted)?;
            vacant.append(frame);
            return Ok(
                if !lane.is_empty() || matches!(input.boundary, Boundary::End) {
                    input::Turn::Pending
                } else {
                    input::Turn::Idle
                },
            );
        }
        if !lane.is_empty() {
            return Ok(input::Turn::Pending);
        }
        match input.boundary {
            Boundary::More => Ok(input::Turn::Idle),
            Boundary::End if input.deframer.is_idle() => {
                let result = match messages.into_single() {
                    Ok(front) => route.respond_call(front.pop(), &mut input.trailers),
                    Err(mut frames) => {
                        frames.clear();
                        Err(Code::InvalidArgument)
                    }
                };
                self.io.input_bytes -= input.charge;
                state.reply(result, self.position.ready(), self.io, self.limits);
                Ok(input::Turn::Complete)
            }
            Boundary::End => Err(Code::Internal),
        }
    }
}

impl<'d, G: call::Application<'d>> events::Stream<'d, FieldPlan<Destination>>
    for Row<'_, '_, 'd, G>
{
    fn data(
        mut self,
        native: &mut Connection<'d, event::Retirement, Destination>,
        data: event::DataPayload<'d>,
        boundary: Boundary,
    ) {
        if let Err(code) = self.stage(data, boundary) {
            self.fail::<false, _>(native, code);
        }
    }
    fn trailers(
        self,
        native: &mut Connection<'d, event::Retirement, Destination>,
        head: Head<FieldPlan<Destination>, ()>,
        boundary: Boundary,
    ) {
        self.trailers(native, head.into_parts().0, boundary);
    }
    fn reset(mut self, native: &mut Connection<'d, event::Retirement, Destination>) {
        let _ = self.clear::<false, _>(native);
        self.row.discard();
    }
}
