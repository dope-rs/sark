use crate::talk;
use dope_manifold::io;
use sark::reply;
use std::num;

/// a stream whose page was called
pub(crate) struct Stream {
    pub(crate) id: num::NonZeroU32,
    pub(crate) state: crate::State,
    pub(crate) come: crate::Come,
    pub(crate) cap: crate::Cap,
    pub(crate) offer: reply::Offer,
    /// it has more to send than it may
    pub(crate) is_shut: bool,
    pub(crate) is_due: bool,
    /// that of its body: until it is read to its end, or as long as the stream if it was kept whole
    pub(crate) room: sark::Room,
}

impl Default for Stream {
    fn default() -> Self {
        Self {
            id: num::NonZeroU32::MIN,
            state: crate::State::Close,
            come: crate::Come::new(None, false),
            cap: crate::Cap::new(0),
            offer: reply::Offer::default(),
            is_shut: false,
            is_due: false,
            room: sark::Room::Free,
        }
    }
}

impl Stream {
    /// `left` is how long its body is, if its head said so, `window` what each stream may be sent
    pub(crate) fn new(
        asker: talk::Asker,
        (left, window): (Option<u64>, i32),
        state: crate::State,
    ) -> Self {
        Self {
            id: asker.stream,
            state,
            come: crate::Come::new(left, asker.is_last),
            cap: asker.cap.unwrap_or(crate::Cap::new(window)),
            offer: asker.offer,
            is_shut: false,
            is_due: false,
            room: sark::Room::Free,
        }
    }

    pub(crate) fn pen<'a>(
        &self,
        shared: &'a crate::Shared,
        ink: &'a mut reply::Ink,
        seen: &'a io::Seen<'a, 'a>,
    ) -> reply::Pen<'a, crate::Plan<'a>> {
        shared.pen(ink, (self.id, shared.most(&self.cap)), self.offer, seen)
    }

    pub(crate) fn held(&self) -> usize {
        match &self.state {
            crate::State::Flows(flow) => flow.held(),
            _ => 0,
        }
    }

    /// has a part of its head still to go
    pub(crate) const fn is_ahead(&self) -> bool {
        use crate::talk::flow::Wire;
        match &self.state {
            crate::State::Sends(send) => send.is_ahead(),
            crate::State::Flows(flow) => matches!(flow.wire, Wire::Open(Some(_), _)),
            _ => false,
        }
    }

    /// so much more of its body the peer may send, once its head is out
    pub(crate) fn lacks(&mut self, pile: &sark::Pile) -> Option<num::NonZeroU32> {
        if self.come.is_last || self.is_ahead() {
            return None;
        }
        let near = match &self.state {
            crate::State::Flows(flow) => {
                let room = flow.room.unwrap_or_default();
                (flow.held() as u64, room as u64)
            }
            _ => (0, 0),
        };
        self.come.lacks((&mut self.room, pile), near)
    }

    /// its body is read to its end: its room goes home
    pub(crate) fn rest(&mut self) {
        if self.come.is_last
            && let crate::State::Flows(flow) = &mut self.state
            && flow.held() == 0
        {
            use dope_manifold::conn::Kept;
            flow.bytes = Kept::new();
            self.room = sark::Room::Free;
        }
    }
}
