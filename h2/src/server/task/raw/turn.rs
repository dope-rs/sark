use crate::{
    server::{self, lane::Plan},
    stream,
};
use dope::core::driver::schedule::{app::Work, clock, ready::Target};
use sark_core::{
    life::{self, Mode as _, exchange},
    manifold::{lane, stream::Boundary},
};
use sark_http::field::date;

/// Borrowed resources for one application admission turn.
pub struct Turn<'meta, 'work, 'd, X: lane::Spec<'d>, C = server::Config> {
    pub owner: X::Conn,
    pub limits: &'meta C,
    pub work: Work<'work, 'd>,
    pub now: clock::Moment<'d>,
    pub clock: &'meta date::Sampled,
    pub wake: Target<'d>,
    pub mode: &'meta mut X::Mode,
    pub report: &'meta mut X::Report,
}

impl<'d, X: Plan<'d>> Turn<'_, '_, 'd, X> {
    pub(in crate::server::task) fn observe_head(
        &mut self,
        key: stream::Key,
        boundary: Boundary,
        admitted: bool,
    ) {
        let call = exchange::Id::new(self.owner, key);
        if admitted {
            self.mode.observe(life::Event::HeadAdmitted(call));
        }
        if boundary == Boundary::End {
            self.mode.observe(life::Event::InputFinished(call));
        }
    }
}
