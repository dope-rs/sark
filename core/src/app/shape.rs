use crate::{head, reply, request};
use std::rc;

/// what a page needs from its request and how it can answer
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shape {
    /// the media the page accepts, if it takes a body
    pub body: Option<request::Media>,
    /// the largest body in bytes
    pub most: usize,
    /// its answers may be compressed
    pub packs: bool,
    /// it reads the body itself as it comes
    pub reads: bool,
    /// it writes its answer itself, piece by piece
    pub writes: bool,
    /// it takes the connection over
    pub pipes: bool,
    /// it asks for the conditions of a file
    pub terms: bool,
}

impl Shape {
    /// a page that takes no body and asks for nothing
    pub const BLANK: Self = Self {
        body: None,
        most: 0,
        packs: false,
        reads: false,
        writes: false,
        pipes: false,
        terms: false,
    };

    /// is the page called with its whole body
    pub const fn is_whole(&self) -> bool {
        self.body.is_some() && !self.reads
    }

    /// does it read or write piece by piece, and so in the turns of its wire
    pub const fn has_flow(&self) -> bool {
        self.reads || self.writes
    }

    /// what a page that writes its answer itself shares with `wire`
    pub fn link(&self, wire: reply::Wire) -> Option<rc::Rc<crate::Link>> {
        let link = || crate::Link::new(wire, self.most).into();
        self.writes.then(link)
    }

    /// the conditions of a file, for a page that asks for them
    pub fn terms<'a>(&self, head: &head::Head<'a>) -> Option<head::Terms<'a>> {
        if self.terms { head.terms() } else { None }
    }

    #[inline(always)]
    pub fn admit(self, head: &head::Head<'_>, has_body: bool) -> Result<(), crate::Refusal> {
        if has_body
            && self
                .body
                .is_some_and(|media| !media.is_named(head.body.media))
        {
            return Err(crate::Refusal::Media);
        }
        if self.packs && head.accept.is_none() {
            return Err(crate::Refusal::Accept);
        }
        if has_body
            && self.body.is_some()
            && let Some(length) = head.body.length
            && length > self.most as u64
        {
            return Err(crate::Refusal::Large);
        }
        Ok(())
    }
}
