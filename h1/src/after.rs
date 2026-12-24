use crate::talk;
use dope_manifold::io;
use sark::{head, reply};

/// so much of a body that nobody reads is passed
const UNREAD: usize = 256 << 10;

/// what an answer and its connection owe to the head that asked
#[derive(Clone, Copy, Debug)]
pub struct After {
    pub(crate) accept: head::Accept,
    pub left: crate::Body,
    pub said: crate::Said,
    pub(crate) packs: bool,
}

impl After {
    pub(crate) const LAST: Self = Self::new(crate::Said::LAST);

    pub(crate) const fn new(said: crate::Said) -> Self {
        Self {
            accept: head::Accept::ANY,
            left: crate::Body::None,
            said,
            packs: false,
        }
    }

    /// the connection ends with this answer if `is_last`, whatever the head said
    pub(crate) fn ends(&mut self, is_last: bool) {
        self.said = self.said.with(crate::Said::LAST.on(is_last));
    }

    /// nobody reads the body: it is passed, unless it is too long for that
    pub(crate) fn skip(&mut self) {
        self.ends(matches!(self.left, crate::Body::Length(left) if left.get() > UNREAD as u64));
    }

    /// so many bytes that have come go back behind the head
    pub(crate) const fn back(self, size: usize) -> Self {
        Self {
            left: crate::Body::sized(size as u64),
            said: self.said.with(crate::Said::BACK),
            ..self
        }
    }

    #[inline(always)]
    pub(crate) fn pen<'a>(
        &self,
        ink: &'a mut reply::Ink,
        seen: &'a io::Seen<'a, 'a>,
    ) -> reply::Pen<'a, crate::Plan<'a>> {
        use sark::reply::Offer;
        let reply::Ink { press, clock } = ink;
        reply::Pen {
            terms: None,
            press: Some(press),
            carrier: crate::Plan::new(clock.date(), self.said),
            offer: Offer {
                packs: self.packs,
                accept: self.accept,
                is_silent: self.said.contains(crate::Said::SILENT),
            },
            seen,
        }
    }

    /// so much of the body is still to come, as its head has said
    pub(crate) fn tell(&self, seen: &io::Seen<'_, '_>) {
        if let crate::Body::Length(left) = self.left {
            seen.tell(left.get());
        }
    }

    /// is nothing left to do when the answer is out
    pub(crate) const fn is_over(&self) -> bool {
        !self.said.contains(crate::Said::LAST) && !self.left.has_body()
    }

    /// what follows a text that is out: its file, or what the head still wants
    pub(crate) fn next(self, file: Option<u64>) -> Option<talk::Owed> {
        if let Some(size) = file {
            Some(talk::Owed::File(self, size))
        } else if self.said.contains(crate::Said::BACK) && self.left.has_body() {
            Some(talk::Owed::Echoes(self))
        } else if self.said.contains(crate::Said::LAST) {
            Some(talk::Owed::Close)
        } else if self.left.has_body() {
            Some(talk::Owed::Skips(self.left, UNREAD))
        } else {
            None
        }
    }

    pub(crate) fn follow(self, sent: reply::Sent) -> Option<talk::Owed> {
        match sent {
            reply::Sent::Near(_) => self.next(None),
            reply::Sent::Text(text) => {
                use sark::reply::Owed;
                Some(talk::Owed::Sends(Owed::from(text).into(), self, None))
            }
            reply::Sent::More(more) => self.more(*more),
            reply::Sent::Busy => Some(talk::Owed::Busy(self)),
        }
    }

    #[cold]
    fn more(self, more: reply::More) -> Option<talk::Owed> {
        use sark::reply::Then;
        let file = match more.then {
            Some(Then::File(rest)) => Some(rest.size()),
            // nobody has opened it
            Some(Then::Later(_)) => return Some(talk::Owed::Close),
            Some(Then::Lines(_)) | None => None,
        };
        match more.text {
            Some(text) => Some(talk::Owed::Sends(text.into(), self, file)),
            None => self.next(file),
        }
    }
}
