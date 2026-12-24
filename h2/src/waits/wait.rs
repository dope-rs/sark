use crate::{frame, window};
use dope::timer;
use dope_manifold::keep;
use sark::{head, reply};
use std::{num, rc};

/// how a request goes on when its body has come
pub(crate) enum Held<H> {
    /// the page and all that it asks of its head
    Asks(H),
    /// the head, for a page that reads it itself, and whether that page waits
    Head(rc::Rc<head::Kept>, bool),
}

/// what a request has only when its body comes in parts or its peer speaks of it alone
pub(crate) struct Parts {
    /// what has come, for a page that keeps its arguments
    pub(crate) kept: Option<rc::Rc<head::Kept>>,
    pub(crate) cap: Option<crate::Cap>,
    /// what its head is refused with when the body is whole
    pub(crate) refusal: Option<sark::Refusal>,
    grant: window::Grant,
    /// free until half of the first window is gone
    pub(crate) room: sark::Room,
    moved: timer::Tick,
}

/// a request whose head is read and whose body has not come to its end
pub(crate) struct Wait<H> {
    pub(crate) held: Held<H>,
    /// its row's, when it gets one
    pub(crate) seat: keep::Seat,
    pub(crate) offer: reply::Offer,
    pub(crate) since: timer::Tick,
    pub(crate) parts: Option<Box<Parts>>,
    size: crate::Size,
}

impl Parts {
    /// those of a request, in the box of one that is over if there is one
    fn of<'a>(
        place: &'a mut Option<Box<Self>>,
        spare: &mut Option<Box<Self>>,
        since: timer::Tick,
    ) -> &'a mut Self {
        place.get_or_insert_with(|| {
            use crate::GRANT;
            let parts = Self {
                kept: None,
                cap: None,
                refusal: None,
                grant: window::Grant::new(GRANT),
                room: sark::Room::Free,
                moved: since,
            };
            match spare.take() {
                Some(mut old) => {
                    *old = parts;
                    old
                }
                None => Box::new(parts),
            }
        })
    }
}

impl<H> Wait<H> {
    #[inline(always)]
    pub(crate) fn new(
        (held, seat): (Held<H>, keep::Seat),
        offer: reply::Offer,
        size: crate::Size,
        since: timer::Tick,
    ) -> Self {
        Self {
            held,
            seat,
            offer,
            since,
            parts: None,
            size,
        }
    }

    /// is this all of the body, and can the page read it where it lies
    pub(crate) fn is_whole(&self, part: &[u8]) -> bool {
        !matches!(self.held, Held::Head(_, true))
            && self.came() == 0
            && self.size.is_whole(part.len())
    }

    pub(crate) fn parts(&mut self, spare: &mut Option<Box<Parts>>) -> &mut Parts {
        Parts::of(&mut self.parts, spare, self.since)
    }

    /// keeps a part, and says whether the page goes on now: with all of it, or refused
    pub(crate) fn push(
        &mut self,
        (spare, kept): (&mut Option<Box<Parts>>, &mut sark::Spare<head::Kept>),
        now: timer::Tick,
        data: frame::Data<'_>,
    ) -> Result<bool, crate::Code> {
        let part = data.body;
        let (most, left) = (self.size.most(), self.size.less(part.len(), data.is_last));
        let parts = Parts::of(&mut self.parts, spare, self.since);
        parts.grant.take(data.size)?;
        parts.moved = now;
        self.size = left?;
        if part.is_empty() {
            return Ok(data.is_last);
        }
        let kept = match &mut self.held {
            Held::Asks(_) => parts.kept.get_or_insert_with(|| kept.body(most)),
            Held::Head(kept, _) => kept,
        };
        match rc::Rc::make_mut(kept).push(part) {
            Ok(()) => Ok(data.is_last),
            Err(refusal) => {
                parts.refusal = Some(refusal);
                Ok(true)
            }
        }
    }

    fn came(&self) -> usize {
        let kept = match &self.held {
            Held::Asks(_) => self.parts.as_deref().and_then(|parts| parts.kept.as_ref()),
            Held::Head(kept, _) => Some(kept),
        };
        kept.map_or(0, |kept| kept.body().len())
    }

    /// how much more its peer may send, if there is room for it
    pub(crate) fn lacks(&mut self, pile: &sark::Pile) -> Option<num::NonZeroU32> {
        let held = self.came() as u64;
        let left = self.size.left(held);
        let Parts { grant, room, .. } = self.parts.as_deref_mut()?;
        if !grant.is_half(sark::Pile::FREE) {
            return None;
        }
        if let sark::Room::Free = room {
            *room = sark::Room::new(held + left);
        }
        if !room.is_ready(pile) {
            return None;
        }
        grant.lacks(room.window(), held, left)
    }

    pub(crate) fn give(&mut self, more: num::NonZeroU32) {
        if let Some(parts) = &mut self.parts {
            parts.grant.give(more);
        }
    }

    /// asks once more for the room that there was not; with a yes its body has all of its time again
    pub(crate) fn is_ready(&mut self, pile: &sark::Pile, now: timer::Tick) -> bool {
        let Some(parts) = self.parts.as_deref_mut() else {
            return true;
        };
        let is_ready = parts.room.is_ready(pile);
        if is_ready {
            parts.moved = now;
        }
        is_ready
    }

    pub(crate) fn is_short(&self) -> bool {
        let parts = self.parts.as_deref();
        parts.is_some_and(|parts| matches!(parts.room, sark::Room::Short(_)))
    }

    pub(crate) fn due(&self, limit: timer::Span) -> timer::Due {
        match self.parts.as_deref() {
            None => self.since.after(limit),
            Some(parts) if self.is_short() => parts.moved.after(sark::Room::PATIENCE),
            Some(parts) => parts.moved.after(limit),
        }
    }
}
