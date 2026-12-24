use crate::around::{self, ids};
use dope_manifold::{io, log};
use sark::{reply, request};
use std::{net, time};

/// a request that is logged, for as long as it is here
pub(super) struct Call<'r> {
    pub(super) id: ids::Id,
    pub(super) start: time::Instant,
    pub(super) request: &'r request::Request<'r>,
}

impl<'r> Call<'r> {
    pub(super) fn new(id: ids::Id, request: &'r request::Request<'r>) -> Self {
        Self {
            id,
            start: time::Instant::now(),
            request,
        }
    }

    pub(super) fn peer(&self) -> Option<net::IpAddr> {
        self.request.peer.map(|peer| peer.ip())
    }

    /// its line is said, or kept for as long as its answer goes on
    pub(super) fn sent<L: log::Log>(
        self,
        note: Option<reply::Note>,
        sent: &reply::Sent,
        seen: Option<&io::Seen<'_, '_>>,
    ) -> Option<around::Record<L>> {
        if sent.is_far() {
            return Some(around::Record::new(&self, note, seen));
        }
        use crate::around::line::Line;
        let line = Line {
            id: self.id,
            start: self.start,
            verb: self.request.head.verb,
            target: self.request.head.target,
            peer: self.peer(),
            link: self.request.link.map(|link| &**link),
            note,
            is_done: !sent.is_lost(),
        };
        L::info(format_args!("{line}"));
        None
    }
}
