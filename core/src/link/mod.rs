use crate::reply;
use dope::timer;
use dope_manifold::io;
use o3::data::bytes;
use std::cell;

pub(super) mod begun;
pub(super) mod way;

/// what a page and its answer share while the answer goes out in parts
pub struct Link {
    pub wire: reply::Wire,
    pub most: usize,
    pub read: timer::Span,
    way: cell::Cell<crate::Way>,
    front: Front,
    rest: cell::Cell<Option<bytes::Rest<reply::Load>>>,
    last: cell::Cell<[&'static [u8]; 2]>,
}

/// how the answer begins
struct Front {
    begun: cell::Cell<Option<crate::Begun>>,
    lines: cell::Cell<Vec<u8>>,
    opening: cell::Cell<Option<reply::Opening>>,
}

impl Link {
    pub const fn new(wire: reply::Wire, most: usize) -> Self {
        use dope_manifold::io::Public;
        Self {
            wire,
            most,
            read: <Public as io::Pace>::READ,
            way: cell::Cell::new(crate::Way::Open),
            front: Front {
                begun: cell::Cell::new(None),
                lines: cell::Cell::new(Vec::new()),
                opening: cell::Cell::new(None),
            },
            rest: cell::Cell::new(None),
            last: cell::Cell::new([b"", b""]),
        }
    }

    pub fn also(&self, lines: Vec<u8>) {
        self.front.lines.set(lines);
    }

    pub fn open(&self, media: &'static reply::Media, headers: &impl reply::Headers) {
        use crate::reply::{Lines, Sheet};
        let mut lines = Sheet::from(self.front.lines.take());
        headers.write(&mut Lines::new(self.wire, &mut lines));
        self.front.begun.set(Some(crate::Begun::Parts));
        self.front.opening.set(Some(reply::Opening {
            media,
            lines: lines.into(),
        }));
    }

    pub fn switch(&self) -> Vec<u8> {
        self.front.begun.set(Some(crate::Begun::Pipe));
        self.front.lines.take()
    }

    pub const fn begun(&self) -> Option<crate::Begun> {
        self.front.begun.get()
    }

    pub fn is_pipe(&self) -> bool {
        self.begun() == Some(crate::Begun::Pipe)
    }

    pub fn take(&self) -> Option<reply::Opening> {
        self.front.opening.take()
    }

    #[inline(always)]
    pub const fn way(&self) -> crate::Way {
        self.way.get()
    }

    pub fn hold(&self, more: reply::Load) {
        self.keep(more.join(self.rest.take()).into());
        if self.way.get() == crate::Way::Open {
            self.way.set(crate::Way::Busy);
        }
    }

    pub fn rest(&self) -> Option<bytes::Rest<reply::Load>> {
        let rest = self.rest.take();
        if rest.is_none() && self.way.get() == crate::Way::Busy {
            self.way.set(crate::Way::Open);
        }
        rest
    }

    pub fn keep(&self, rest: bytes::Rest<reply::Load>) {
        self.rest.set(Some(rest));
    }

    pub fn shut(&self) {
        self.way.set(crate::Way::Shut);
        self.end(b"", b"");
    }

    pub fn end(&self, done: &'static [u8], lost: &'static [u8]) {
        self.last.set([done, lost]);
    }

    pub fn last(&self, is_lost: bool) -> &'static [u8] {
        self.last.get()[usize::from(is_lost)]
    }
}
