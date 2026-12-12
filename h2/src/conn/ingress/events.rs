use o3::mem;
use sark_http::field::metadata::section::Policy;

use crate::block::Initial;
use crate::{conn::event, frame::numbers, stream};

type Vacant<'a, 'd, P, E, R> = mem::raw::Vacant<'a, event::Event<'d, R, P, E>>;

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
        stream: stream::Key,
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
