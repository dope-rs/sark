//! Canonical generational identity registry for one connection-local book.

use crate::manifold::{
    Phase,
    requests::{
        self,
        book::{Book, timers},
    },
};

impl<
    'd,
    A: crate::manifold::server::Application<'d, ID>,
    M: dope_quic::stream::release::Mode,
    const ID: u8,
> Book<'d, A, M, ID>
{
    pub(in crate::manifold) fn resolve_due(&self, due: timers::Due) -> Option<timers::Resolved> {
        self.entries
            .try_id(due.key())
            .map(|id| timers::Resolved::new(id, due.phase()))
    }

    pub(in crate::manifold) fn request_phase(&self, id: requests::Id) -> Phase {
        self.entries
            .find(id)
            .map_or(Phase::Missing, |found| found.phase())
    }

}
