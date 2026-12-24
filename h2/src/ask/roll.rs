use std::num;

/// how far a connection is
#[derive(Clone, Copy, PartialEq)]
enum Phase {
    /// nothing is said yet
    Start,
    /// our hello is out, and the settings of the peer have to come before all else
    Hello,
    Open,
}

/// whether one more stream may open, and which there were
pub(crate) struct Roll {
    phase: Phase,
    /// no other opens, none above this one is answered, and why
    end: Option<(u32, crate::Code)>,
    /// the newest stream
    last: Option<num::NonZeroU32>,
    /// so many at once, as the peer says now
    most: u32,
}

impl Roll {
    pub(super) const NEW: Self = Self {
        phase: Phase::Start,
        end: None,
        last: None,
        most: u32::MAX,
    };

    pub(super) fn is_new(&self) -> bool {
        self.phase == Phase::Start
    }

    pub(super) const fn hello(&mut self) {
        self.phase = Phase::Hello;
    }

    /// the peer has said its settings
    pub(super) fn is_met(&self) -> bool {
        self.phase == Phase::Open
    }

    pub(super) const fn end(&self) -> Option<(u32, crate::Code)> {
        self.end
    }

    /// may one more open beside so many? one alone before the peer has said how many it takes
    pub(super) fn is_free(&self, open: usize) -> bool {
        let most = if self.is_met() {
            use crate::STREAMS;
            STREAMS.min(self.most as usize)
        } else {
            1
        };
        self.end.is_none() && open < most
    }

    /// the number of the next stream
    pub(super) const fn next(&self) -> num::NonZeroU32 {
        match self.last {
            None => num::NonZeroU32::MIN,
            Some(last) => last.saturating_add(2),
        }
    }

    /// that one is open; behind the highest number there is no other
    pub(super) fn open(&mut self) {
        const TOP: u32 = i32::MAX as u32;
        let next = self.next();
        self.last = Some(next);
        if next.get() == TOP {
            self.shut(TOP, crate::Code::Done);
        }
    }

    /// was it one of ours
    pub(super) fn is_known(&self, stream: num::NonZeroU32) -> bool {
        stream.get() & 1 == 1 && Some(stream) <= self.last
    }

    /// the peer has said its settings, and in them how many it takes, if that has changed
    pub(super) const fn hear(&mut self, most: Option<u32>) {
        if let Some(most) = most {
            self.most = most;
        }
        self.phase = Phase::Open;
    }

    /// a second word of its end may only take back
    pub(super) fn shut(&mut self, last: u32, code: crate::Code) {
        if self.end.is_none_or(|(old, _code)| last < old) {
            self.end = Some((last, code));
        }
    }
}
