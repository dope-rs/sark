use o3::mem::slot;
use sark_core::http::field::metadata::section::Policy;

use crate::block::Initial;
use crate::{conn::event, frame::numbers};

type Vacant<'a, 'd, P, E, R> = slot::Vacant<'a, event::Event<'d, R, P, E>, (), slot::Tagged>;

/// An admitted terminal notification retained until stream cleanup commits.
pub(crate) struct Reset<'a, 'd, P: Policy, E: event::Evidence, R: Initial> {
    vacant: Vacant<'a, 'd, P, E, R>,
    validation: Option<event::Rejected>,
}

impl<'a, 'd, P: Policy, E: event::Evidence, R: Initial> Reset<'a, 'd, P, E, R> {
    pub(crate) fn new(vacant: Vacant<'a, 'd, P, E, R>, check: Option<event::Rejected>) -> Self {
        Self {
            vacant,
            validation: check,
        }
    }

    pub(crate) fn commit(
        self,
        stream: crate::Key,
        error: numbers::ErrorCode,
        retired: Option<E::Retired>,
    ) {
        let _ = self.vacant.insert(event::Event::StreamReset {
            stream_id: stream,
            error,
            retired,
            validation: self.validation,
        });
    }
}
