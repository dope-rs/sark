use std::num;

/// no window of HTTP/2 is larger
const MOST: u64 = i32::MAX as u64;

/// what the peer may still send
pub(crate) struct Grant(u32);

impl Grant {
    pub(crate) const fn new(window: u32) -> Self {
        Self(window)
    }

    /// what of it is left behind a part of this size
    pub(crate) fn less(&self, size: u32) -> Option<Self> {
        self.0.checked_sub(size).map(Self)
    }

    pub(crate) fn take(&mut self, size: u32) -> Result<(), crate::Code> {
        *self = self.less(size).ok_or(crate::Code::Flow)?;
        Ok(())
    }

    /// half of such a window is gone
    pub(crate) fn is_half(&self, window: u64) -> bool {
        u64::from(self.0) <= window / 2
    }

    /// what is missing beside what is held, once half a window is gone; a small step is only the last of a body
    pub(crate) fn lacks(&self, window: u64, held: u64, left: u64) -> Option<num::NonZeroU32> {
        if !self.is_half(window) {
            return None;
        }
        let rest = left.min(window.saturating_sub(held));
        let more = rest.min(MOST).saturating_sub(self.0.into());
        if 2 * more < window.min(MOST) && rest < left {
            return None;
        }
        num::NonZeroU32::new(more as u32)
    }

    pub(crate) const fn give(&mut self, more: num::NonZeroU32) {
        self.0 += more.get();
    }
}
