use dope::core::driver::schedule::clock;
use o3::depot::{arena::slab::key, heap::keyed};
use sark_core::deadline::{
    control,
    staging::{Fit, Store},
    timeline::Transition,
};

use crate::manifold::requests;

type Key = key::Handle<requests::Tag>;

pub(in crate::manifold) struct Timers<'d, E: control::State<'d, Key>> {
    pub(in crate::manifold) state: E,
    staging: E::Staged,
}

impl<'d, E: control::State<'d, Key>> Timers<'d, E> {
    pub(super) const fn new(state: E) -> Self {
        Self {
            state,
            staging: E::Staged::EMPTY,
        }
    }

    pub(in crate::manifold) fn stage(
        &mut self,
        key: Key,
        step: Transition,
        now: clock::Moment<'d>,
    ) -> Result<control::Change, keyed::Error<Key>> {
        let Some(staging) = self.staging.active() else {
            return Ok(control::Change::Unchanged);
        };
        let seat = match staging.append(key, step) {
            Fit::Kept => return Ok(control::Change::Unchanged),
            Fit::Vacant(seat) => seat,
            Fit::Held => {
                let (seat, flushed) = staging.flush(&mut self.state, now);
                flushed?;
                seat
            }
        };
        if step == Transition::AwaitingHead {
            seat.start(key, step);
            return Ok(control::Change::Unchanged);
        }
        self.state.transition(key, step, now)
    }

    pub(in crate::manifold) fn flush(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Result<(), keyed::Error<Key>> {
        if let Some(staging) = self.staging.active() {
            let (_, flushed) = staging.flush(&mut self.state, now);
            flushed?;
        }
        Ok(())
    }
}
