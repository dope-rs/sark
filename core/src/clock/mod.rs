use dope::timer;

pub(super) mod date;

const SECOND: u64 = 1_000_000_000;

pub struct Clock {
    second: u64,
    until: timer::Tick,
    date: crate::Date,
}

impl Clock {
    /// the second of now by the time of day, good until the steady clock says that it is over
    #[cold]
    pub fn new(now: timer::Tick) -> Self {
        use dope_sys::System;
        use std::time::Duration;
        let day = System::now();
        let second = day.to_secs().get();
        Self {
            second,
            until: now + Duration::from_nanos(SECOND - day.get() % SECOND),
            date: crate::Date::new(second),
        }
    }

    /// a turn begins: which second is it
    #[inline]
    pub fn stamp(&mut self, now: timer::Tick) -> u64 {
        if now >= self.until {
            *self = Self::new(now);
        }
        self.second
    }

    /// the date of the last stamp
    pub const fn date(&self) -> &crate::Date {
        &self.date
    }
}
