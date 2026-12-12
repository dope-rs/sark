use crate::{
    Code, FieldPlan, Retained, message,
    protocol::{request, section::Destination},
    server::{
        BLOCKED, Connection, Marked, OUTPUT, Ready, SEMANTIC, call, config::Limits, input,
        output::Phase, runtime::state,
    },
};
use o3::depot::{
    self,
    index::{self, set},
    queue::{links, pool},
};
use sark_core::manifold::{schedule, stream::Boundary};
use sark_h2::{
    conn::{self, event},
    frame::numbers::ErrorCode,
    server::task::works::events,
    stream::Key,
};
use sark_http::field::metadata::section::{rules::RawSelection, state::decode::Head};
use std::num::NonZero;

type Entry<'a, 'd, G> = schedule::Occupied<
    'a,
    Key,
    call::raw::State<
        'd,
        G,
        <G as call::raw::Application<'d>>::Producer,
        Code,
        <G as call::raw::Application<'d>>::Trailers,
    >,
    conn::DataBlock,
>;

pub(in crate::server) struct Row<'a, 'd, G: call::raw::Application<'d>> {
    pub(super) io: &'a mut state::raw::Io<'d>,
    pub(super) row: Entry<'a, 'd, G>,
    pub(super) ready: Ready<'a>,
    pub(super) limits: &'a Limits,
}

impl<'a, 'd, G: call::raw::Application<'d>> Row<'a, 'd, G> {
    pub(super) fn ready<'s>(readyset: &'s Marked, key: Key) -> Ready<'s> {
        unsafe {
            depot::raw::Project::project(
                readyset,
                index::Ordinal::new(links::Index::from(key).get()),
            )
        }
    }

    fn lanes<'s>(
        store: &'s mut input::Store<'d>,
        ready: &Ready<'_>,
    ) -> (
        pool::raw::Lane<'s, event::DataPayload<'d>>,
        pool::raw::Lane<'s, message::Frame<'d>>,
        &'s mut usize,
    ) {
        let index = ready.index().raw();
        unsafe {
            (
                depot::raw::Project::project(&mut store.data, index),
                depot::raw::Project::project(&mut store.messages, index),
                &mut store.used,
            )
        }
    }

    pub(super) fn clear_row(
        io: &mut state::raw::Io<'d>,
        ready: &Ready<'_>,
        row: &mut call::raw::State<'d, G, G::Producer, Code, G::Trailers>,
        released: &mut bool,
    ) {
        match row {
            call::raw::State::Input { input, .. } => {
                let (mut data, mut messages, used) = Self::lanes(&mut io.input, ready);
                data.clear();
                *used -= input.charge;
                input.charge = 0;
                messages.clear();
            }
            call::raw::State::Unary { pending, .. } | call::raw::State::Stream { pending, .. } => {
                io.clear_output(pending, released);
            }
            call::raw::State::Status { .. } => {}
        }
    }

    pub(super) fn clear<const EXPIRED: bool, E: event::Evidence>(
        &mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
    ) {
        let key = self.row.key();
        if !EXPIRED {
            self.io.cancel(key);
        }
        if native.egress().discard(key).is_continue() {
            self.row.wake_egress();
        }
        let mut released = false;
        Self::clear_row(self.io, &self.ready, self.row.get_mut(), &mut released);
        if released {
            self.io.work.released(self.io.capacity.get());
        }
        self.ready.clear(set::Id::at::<SEMANTIC>());
        self.ready.clear(set::Id::at::<OUTPUT>());
        self.ready.clear(set::Id::at::<BLOCKED>());
    }

    pub(super) fn fail<const EXPIRED: bool, E: event::Evidence>(
        mut self,
        native: &mut Connection<'d, E, impl RawSelection>,
        code: Code,
    ) {
        self.clear::<EXPIRED, _>(native);
        let mut entry = self.row;
        let phase = match entry.get_mut() {
            call::raw::State::Input { .. } => Phase::Head,
            call::raw::State::Unary { phase, .. } | call::raw::State::Stream { phase, .. } => {
                match *phase {
                    Phase::Head => Phase::Head,
                    Phase::Body => Phase::Body,
                    Phase::Partial(()) => {
                        let key = entry.key();
                        entry.discard();
                        native.egress().cancel(key, ErrorCode::InternalError);
                        return;
                    }
                }
            }
            call::raw::State::Status { phase, .. } => *phase,
        };
        *entry.get_mut() = call::raw::State::Status { code, phase };
        entry.activate(schedule::Activation::control(None));
    }

    pub(super) fn stage(
        &mut self,
        chunk: event::DataPayload<'d>,
        boundary: Boundary,
    ) -> Result<bool, Code> {
        let call::raw::State::Input { input, .. } = self.row.get_mut() else {
            return Ok(false);
        };
        let limits = self.limits.input();
        let (lane, _, used) = Self::lanes(&mut self.io.input, &self.ready);
        Self::admit(
            input,
            lane,
            used,
            chunk,
            boundary,
            limits.stream_wire(),
            limits.wire(),
        )
    }

    pub(super) fn staged<E: event::Evidence>(
        self,
        native: &mut Connection<'d, E, impl RawSelection>,
        staged: Result<bool, Code>,
    ) {
        match staged {
            Ok(true) => self.ready.set(set::Id::at::<SEMANTIC>()),
            Ok(false) => {}
            Err(code) => self.fail::<false, _>(native, code),
        }
    }

    fn admit(
        input: &mut input::Input<'d, G::Trailers>,
        mut lane: pool::raw::Lane<'_, event::DataPayload<'d>>,
        total: &mut usize,
        chunk: event::DataPayload<'d>,
        boundary: Boundary,
        local: usize,
        limit: usize,
    ) -> Result<bool, Code> {
        if chunk.is_empty() {
            drop(chunk);
            if matches!(input.boundary, Boundary::End) {
                return Err(Code::Internal);
            }
            input.boundary = boundary;
            return Ok(matches!(boundary, Boundary::End) || !lane.is_empty());
        }
        if matches!(input.boundary, Boundary::End) {
            return Err(Code::Internal);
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
                if let call::raw::State::Input { input, .. } = self.row.get_mut()
                    && matches!(boundary, Boundary::End)
                {
                    input.trailers = G::Trailers::from(trailers);
                    input.boundary = Boundary::End;
                    self.ready.set(set::Id::at::<SEMANTIC>());
                }
            }
        }
    }

    pub(super) fn step(&mut self) -> Result<input::Turn, Code> {
        let input = unsafe { self.row.get_mut().input() };
        let (mut lane, mut messages, _) = Self::lanes(&mut self.io.input, &self.ready);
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
            let count = NonZero::<usize>::MIN.saturating_add(messages.count().get());
            if count.get() > self.limits.input().messages() {
                return Err(Code::ResourceExhausted);
            }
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
            Boundary::End if input.deframer.is_idle() => Ok(input::Turn::Complete),
            Boundary::End => Err(Code::Internal),
        }
    }
}

impl<'d, G: call::raw::Application<'d>> events::Stream<'d, FieldPlan<Destination>>
    for Row<'_, 'd, G>
{
    fn data(
        mut self,
        native: &mut Connection<'d, event::Retirement, Destination>,
        data: event::DataPayload<'d>,
        boundary: Boundary,
    ) {
        let staged = self.stage(data, boundary);
        self.staged(native, staged);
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
        self.clear::<false, _>(native);
        self.row.discard();
    }
}
