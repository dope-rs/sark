use dope::core::driver::schedule::clock;
use o3::depot::{arena::slab::key, heap::keyed};
use sark_core::deadline::{
    control,
    staging::{Fit, Staging},
    timeline::Transition,
};

use crate::manifold::requests;

pub(in crate::manifold) struct Timers<E> {
    pub(in crate::manifold) state: E,
    pub(in crate::manifold) staging: Staging<key::Handle<requests::Tag>>,
}

impl<E> Timers<E> {
    pub(super) const fn new(state: E) -> Self {
        Self {
            state,
            staging: Staging::EMPTY,
        }
    }

    pub(in crate::manifold) fn stage<'d>(
        &mut self,
        key: key::Handle<requests::Tag>,
        step: Transition,
        now: clock::Moment<'d>,
    ) -> Result<control::Change, keyed::Error<key::Handle<requests::Tag>>>
    where
        E: control::State<'d, key::Handle<requests::Tag>>,
    {
        if !E::ENABLED {
            return Ok(control::Change::Unchanged);
        }
        match self.staging.append(key, step) {
            Fit::Kept => Ok(control::Change::Unchanged),
            Fit::Vacant(seat) if step == Transition::AwaitingHead => {
                seat.start(key, step);
                Ok(control::Change::Unchanged)
            }
            Fit::Vacant(_) | Fit::Held => self.settle(key, step, now),
        }
    }

    fn settle<'d>(
        &mut self,
        key: key::Handle<requests::Tag>,
        step: Transition,
        now: clock::Moment<'d>,
    ) -> Result<control::Change, keyed::Error<key::Handle<requests::Tag>>>
    where
        E: control::State<'d, key::Handle<requests::Tag>>,
    {
        let (seat, flushed) = self.staging.flush(&mut self.state, now);
        flushed?;
        if step == Transition::AwaitingHead {
            seat.start(key, step);
            return Ok(control::Change::Unchanged);
        }
        self.state.transition(key, step, now)
    }
}
