use crate::{frame, window};
use dope_manifold::io;
use std::num;

/// the body of one stream as it comes
pub(crate) struct Come {
    grant: window::Grant,
    size: crate::Size,
    pub(crate) is_last: bool,
}

impl Come {
    pub(crate) const fn new(told: Option<u64>, is_last: bool) -> Self {
        use crate::GRANT;
        Self {
            grant: window::Grant::new(GRANT),
            size: crate::Size::new(told, usize::MAX),
            is_last,
        }
    }

    pub(crate) fn take(
        &mut self,
        data: frame::Data<'_>,
        seen: &io::Seen<'_, '_>,
    ) -> Result<(), crate::Code> {
        if self.is_last {
            return Err(crate::Code::Closed);
        }
        self.grant.take(data.size)?;
        self.size = self.size.less(data.body.len(), data.is_last)?;
        self.is_last = data.is_last;
        if !data.is_last {
            self.size.tell(seen, data.size);
        }
        Ok(())
    }

    /// what its page has read the peer may send again, and more than a window ahead if there is a share for it
    pub(crate) fn lacks(
        &self,
        (room, pile): (&mut sark::Room, &sark::Pile),
        (held, most): (u64, u64),
    ) -> Option<num::NonZeroU32> {
        if !self.grant.is_half(room.window()) {
            return None;
        }
        let left = self.size.left(held);
        if let sark::Room::Free = room {
            *room = sark::Room::ahead(held + left.min(most), pile);
        }
        self.grant.lacks(room.window(), held, left)
    }

    pub(crate) const fn give(&mut self, more: num::NonZeroU32) {
        self.grant.give(more);
    }
}
