use std::num;

/// what we may still send
#[derive(Clone, Copy)]
pub(crate) struct Cap(i32);

impl Cap {
    pub(crate) const fn new(window: i32) -> Self {
        Self(window)
    }

    pub(crate) fn left(&self) -> usize {
        self.0.max(0) as usize
    }

    pub(crate) fn spend(&mut self, sent: usize) {
        self.0 -= sent as i32;
    }

    pub(crate) fn add(&mut self, more: num::NonZeroU32) -> Result<(), crate::Code> {
        let sum = self.0.checked_add_unsigned(more.get());
        self.0 = sum.ok_or(crate::Code::Flow)?;
        Ok(())
    }

    pub(crate) fn shift(&mut self, old: i32, new: i32) -> Result<(), crate::Code> {
        let next = i64::from(self.0) + i64::from(new) - i64::from(old);
        self.0 = i32::try_from(next).map_err(|_range| crate::Code::Flow)?;
        Ok(())
    }
}
