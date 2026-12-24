use dope_manifold::io;
use sark::reply;
use std::num;

/// whom an answer goes to
#[derive(Clone, Copy)]
pub(crate) struct Asker {
    pub(crate) stream: num::NonZeroU32,
    /// what it may be sent, once the peer has spoken of its stream alone
    pub(crate) cap: Option<crate::Cap>,
    pub(crate) is_last: bool,
    pub(crate) offer: reply::Offer,
}

impl Asker {
    /// what its answer is written with as long as it has no row
    #[inline(always)]
    pub(crate) fn pen<'a>(
        self,
        shared: &'a crate::Shared,
        ink: &'a mut reply::Ink,
        seen: &'a io::Seen<'a, 'a>,
    ) -> reply::Pen<'a, crate::Plan<'a>> {
        let most = match self.cap {
            Some(cap) => shared.most(&cap),
            None => shared.trunk.cap.left().min(shared.settings.near()),
        };
        shared.pen(ink, (self.stream, most), self.offer, seen)
    }
}
