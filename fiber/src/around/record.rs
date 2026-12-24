use crate::around::{call, ids};
use dope_manifold::log;
use sark::{reply, request};
use std::{marker, net, rc, time};

/// what the log needs of a request that is over while its answer goes on
pub struct Record<L: log::Log> {
    id: ids::Id,
    start: time::Instant,
    verb: sark::Verb,
    /// path and query, and where the path ends
    target: (Vec<u8>, usize),
    peer: Option<net::IpAddr>,
    link: Option<rc::Rc<sark::Link>>,
    note: Option<reply::Note>,
    is_done: bool,
    log: marker::PhantomData<fn(L)>,
}

impl<L: log::Log> Record<L> {
    pub(super) fn new(call: &call::Call<'_>, note: Option<reply::Note>) -> Self {
        let head = call.request.head;
        let request::Target { path, query } = head.target;
        Self {
            id: call.id,
            start: call.start,
            verb: head.verb,
            target: ([path, b"?", query].concat(), path.len()),
            peer: call.peer(),
            link: call.request.link.cloned(),
            note,
            is_done: false,
            log: marker::PhantomData,
        }
    }

    pub(super) const fn id(&self) -> ids::Id {
        self.id
    }

    /// itself again if the answer still goes on
    pub(super) fn sent(mut self, note: Option<reply::Note>, sent: &reply::Sent) -> Option<Self> {
        self.note = self.note.or(note);
        let is_over = !sent.is_far();
        self.is_done = is_over && !sent.is_lost();
        (!is_over).then_some(self)
    }
}

impl<L: log::Log> Drop for Record<L> {
    fn drop(&mut self) {
        use crate::around::line::Line;
        let (target, end) = &self.target;
        let line = Line {
            id: self.id,
            start: self.start,
            verb: self.verb,
            target: request::Target {
                path: &target[..*end],
                query: &target[end + 1..],
            },
            peer: self.peer,
            link: self.link.as_deref(),
            note: self.note,
            is_done: self.is_done,
        };
        L::info(format_args!("{line}"));
    }
}
