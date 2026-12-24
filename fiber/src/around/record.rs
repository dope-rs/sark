use crate::around::{call, ids};
use dope_manifold::{conn, io, log};
use sark::{reply, request};
use std::{marker, net, rc, time};

/// so much of a path and its query has its room in the place of the page
const NEAR: usize = 512;

/// what the log needs of a request that is over while its answer goes on
pub struct Record<L: log::Log> {
    id: ids::Id,
    start: time::Instant,
    verb: sark::Verb,
    asked: Asked,
    peer: Option<net::IpAddr>,
    link: Option<rc::Rc<sark::Link>>,
    note: Option<reply::Note>,
    is_done: bool,
    log: marker::PhantomData<fn(L)>,
}

/// what was asked for
struct Asked {
    /// path and query
    text: Vec<u8>,
    /// where the path ends
    end: usize,
    /// for a long one
    _loan: Option<conn::Loan>,
}

/// where there is no memory for a long one, three dots stand for its end
fn asked(target: request::Target<'_>, seen: Option<&io::Seen<'_, '_>>) -> Asked {
    let mut text = [target.path, b"?", target.query].concat();
    let mut loan = None;
    if text.len() > NEAR {
        loan = seen.and_then(|seen| seen.lend(text.capacity() as u32));
        if loan.is_none() {
            text.truncate(NEAR - 3);
            text.extend_from_slice(b"...");
            text.shrink_to_fit();
        }
    }
    Asked {
        end: target.path.len().min(text.len()),
        text,
        _loan: loan,
    }
}

impl<L: log::Log> Record<L> {
    pub(super) fn new(
        call: &call::Call<'_>,
        note: Option<reply::Note>,
        seen: Option<&io::Seen<'_, '_>>,
    ) -> Self {
        let head = call.request.head;
        Self {
            id: call.id,
            start: call.start,
            verb: head.verb,
            asked: asked(head.target, seen),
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
        let Asked { text, end, .. } = &self.asked;
        let line = Line {
            id: self.id,
            start: self.start,
            verb: self.verb,
            target: request::Target {
                path: &text[..*end],
                query: text.get(end + 1..).unwrap_or_default(),
            },
            peer: self.peer,
            link: self.link.as_deref(),
            note: self.note,
            is_done: self.is_done,
        };
        L::info(format_args!("{line}"));
    }
}
