use dope::{timer, wake};

/// the work, time and wake handle lent to a page for one turn
pub struct Seat<'w, 'd, W> {
    pub work: &'w mut W,
    pub now: timer::Tick,
    pub wake: wake::Wake<'d>,
}

impl<'d, W> Seat<'_, 'd, W> {
    #[inline(always)]
    pub fn again(&mut self) -> Seat<'_, 'd, W> {
        Seat {
            work: &mut *self.work,
            now: self.now,
            wake: self.wake,
        }
    }
}
