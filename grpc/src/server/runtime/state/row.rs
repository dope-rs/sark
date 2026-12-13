use crate::Key;
use crate::{
    Code, FieldPlan, message,
    protocol::request,
    server::{
        BLOCKED, Connection, OUTPUT, SEMANTIC, call, config::Limits, input, output::Headers,
        runtime::state,
    },
};
use o3::depot::queue::indexed::lanes::Position;
use sark_core::http::field::metadata::section::{rules::RawSelection, state::decode::Head};
use sark_core::manifold::{
    schedule::{self, seat},
    stream::Boundary,
};
use sark_h2::{
    conn::{self, event},
    frame::numbers::ErrorCode,
    server::task::works::events,
};

pub(super) struct Row<'a, 'bank, 'd, G: call::Application<'d>, D = seat::Timer<'a, 'd>> {
    pub(super) io: &'a mut state::Io<'d>,
    pub(super) row:
        seat::Occupied<'a, Key, call::State<'d, G>, conn::DataBlock, { schedule::LANES }, D>,
    pub(super) position: Position<'a, state::Queues<'bank, 'd>>,
    pub(super) limits: &'a Limits,
}

type Cleared<'a, 'bank, 'd, G> = Row<'a, 'bank, 'd, G, seat::Disarmed>;

impl<'a, 'bank, 'd, G: call::Application<'d>> From<Row<'a, 'bank, 'd, G>>
    for Cleared<'a, 'bank, 'd, G>
{
    fn from(call: Row<'a, 'bank, 'd, G>) -> Self {
        Self {
            io: call.io,
            row: call.row.disarm(),
            position: call.position,
            limits: call.limits,
        }
    }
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

    pub(super) fn stage(
        &mut self,
        chunk: event::DataPayload<'d>,
        boundary: Boundary,
    ) -> Result<(), Code> {
        let call::State::Input { input, .. } = self.row.get_mut() else {
            return Ok(());
        };
        if matches!(input.boundary, Boundary::End) {
            return Err(Code::Internal);
        }
        let mut lane = self.position.first();
        let added = chunk.len();
        if added == 0 {
            drop(chunk);
            if matches!(boundary, Boundary::More) && lane.is_empty() {
                return Ok(());
            }
        } else {
            let limits = self.limits.input();
            let total = &mut self.io.input_bytes;
            let charge = input.charge.checked_add(added).ok_or(Code::Internal)?;
            let used = total.checked_add(added).ok_or(Code::Internal)?;
            if charge > limits.stream_wire() || used > limits.wire() {
                return Err(Code::ResourceExhausted);
            }
            lane.vacant().ok_or(Code::ResourceExhausted)?.append(chunk);
            input.charge = charge;
            *total = used;
        }
        input.boundary = boundary;
        self.position.ready().set(SEMANTIC);
        Ok(())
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

impl<'d, G: call::Application<'d>> Cleared<'_, '_, 'd, G> {
    fn clear<E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
    ) -> Option<Headers> {
        let key = self.row.key();
        if native.egress().discard(key).is_continue() {
            self.row.wake_egress();
        }
        let mut released = false;
        let phase = Row::<G>::clear_row::<false>(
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
}

impl<'a, 'bank, 'd, G: call::Application<'d>, D> Row<'a, 'bank, 'd, G, D>
where
    Cleared<'a, 'bank, 'd, G>: From<Self>,
{
    pub(super) fn fail<E: event::Evidence>(
        self,
        native: &mut Connection<'d, E, impl RawSelection>,
        code: Code,
    ) {
        let mut call = Cleared::from(self);
        let Some(phase) = call.clear(native) else {
            let key = call.row.key();
            call.row.discard();
            native.egress().cancel(key, ErrorCode::InternalError);
            return;
        };
        *call.row.get_mut() = call::State::Status { code, phase };
        call.row.activate(schedule::Activation::control(None));
    }
}

impl<'d, G: call::Application<'d>, F: RawSelection, E: event::Evidence>
    events::Stream<'d, FieldPlan<F>, E> for Row<'_, '_, 'd, G>
{
    fn data(
        mut self,
        native: &mut Connection<'d, E, F>,
        data: event::DataPayload<'d>,
        boundary: Boundary,
    ) {
        if let Err(code) = self.stage(data, boundary) {
            self.fail(native, code);
        }
    }
    fn trailers(
        mut self,
        native: &mut Connection<'d, E, F>,
        head: Head<FieldPlan<F>, ()>,
        boundary: Boundary,
    ) {
        match request::Head::trailers(head.into_parts().0) {
            Err(error) => self.fail(native, error.code()),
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
    fn reset(self, native: &mut Connection<'d, E, F>) {
        let mut call = Cleared::from(self);
        let _ = call.clear(native);
        call.row.discard();
    }
}
