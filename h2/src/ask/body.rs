use crate::{ask::hello, frame, window};
use std::num;

pub(super) const BAD: crate::Cut = crate::Cut::Wrong(sark::Refusal::Bad);

/// the body of an answer as it comes, and how long its asker lets it be
pub(crate) struct Body {
    grant: window::Grant,
    size: crate::Size,
    came: u64,
    limit: u32,
}

impl Body {
    pub(super) const fn new(limit: u32) -> Self {
        Self {
            grant: window::Grant::new(hello::WINDOW),
            size: crate::Size::new(None, limit as usize),
            came: 0,
            limit,
        }
    }

    /// its head is here, and says how long it is or nothing of it
    pub(super) fn told(&mut self, told: Option<u64>) -> Result<(), crate::Cut> {
        if told.is_some_and(|told| told > self.limit.into()) {
            return Err(crate::Cut::Long);
        }
        self.size = crate::Size::new(told, self.limit as usize);
        Ok(())
    }

    /// no part comes any more: it has to be as long as it was said
    pub(super) fn over(&mut self) -> Result<(), crate::Cut> {
        self.size = self.size.less(0, true).map_err(|_code| BAD)?;
        Ok(())
    }

    pub(super) fn take(&mut self, data: frame::Data<'_>) -> Result<(), crate::Cut> {
        self.grant.take(data.size).map_err(|_code| BAD)?;
        let size = self.size.less(data.body.len(), data.is_last);
        self.size = size.map_err(|_code| BAD)?;
        self.came += data.body.len() as u64;
        if self.came > self.limit.into() {
            return Err(crate::Cut::Long);
        }
        Ok(())
    }

    /// how much more the peer may send, never more than it may be long
    pub(super) fn lacks(&mut self) -> Option<num::NonZeroU32> {
        let left = self.size.left(self.came);
        let more = self.grant.lacks(hello::WINDOW.into(), 0, left)?;
        self.grant.give(more);
        Some(more)
    }
}
