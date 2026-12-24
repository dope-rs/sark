use dope::timer;

/// so long a peer may be silent while a request waits for it, and as long again before it answers a PING
const QUIET: timer::Span = timer::Span::ms(10_000);
/// who answers one later than this gets no new request
const SLOW: timer::Span = timer::Span::ms(1_000);
/// who has answered one is not asked again before: a server may count them
const LATER: timer::Span = timer::Span::ms(300_000);

/// whether the peer is there: asked only when a request waits and nothing comes
pub(crate) struct Pulse {
    /// when something came last
    heard: Option<timer::Tick>,
    /// when a PING went out that nothing has followed yet
    asked: Option<timer::Tick>,
    rest: timer::Due,
    /// a request was given up before anything came behind it
    is_due: bool,
}

/// what a connection has to do about it now
pub(crate) enum Beat {
    /// nothing, until then
    Calm(timer::Due),
    Ask,
    Dead,
}

impl Pulse {
    pub(crate) const NEW: Self = Self {
        heard: None,
        asked: None,
        rest: timer::Due::PAST,
        is_due: false,
    };

    /// nobody knows whether the peer is there
    pub(crate) const fn is_open(&self) -> bool {
        self.asked.is_some() || self.is_due
    }

    /// nor will the next request wait to learn it
    pub(crate) fn is_slow(&self, now: timer::Tick) -> bool {
        self.asked
            .is_some_and(|asked| asked.after(SLOW).is_past(now))
    }

    /// something came at that moment: whatever it is, the peer is there
    pub(crate) fn came(&mut self, at: timer::Tick) {
        self.heard = self.heard.max(Some(at));
        if self.asked.is_some_and(|asked| at > asked) {
            self.asked = None;
            self.rest = at.after(LATER);
        }
    }

    /// a request that went out at `since` was given up by who asked
    pub(crate) fn given(&mut self, since: timer::Tick) {
        self.is_due |= self.asked.is_none() && self.heard <= Some(since);
    }

    /// a PING is out: when somebody has to look for its answer
    pub(crate) const fn ask(&mut self, now: timer::Tick) -> timer::Due {
        self.asked = Some(now);
        self.is_due = false;
        now.after(SLOW)
    }

    /// `since`: when the oldest request went out that waits
    pub(crate) fn beat(&self, since: Option<timer::Tick>, now: timer::Tick) -> Beat {
        if let Some(asked) = self.asked {
            let due = if self.is_slow(now) {
                asked.after(QUIET)
            } else {
                asked.after(SLOW)
            };
            return if due.is_past(now) {
                Beat::Dead
            } else {
                Beat::Calm(due)
            };
        }
        if self.is_due {
            return Beat::Ask;
        }
        let Some(quiet) = since.map(|since| since.max(self.heard.unwrap_or(since))) else {
            return Beat::Calm(timer::Due::NONE);
        };
        let due = quiet.after(QUIET);
        if !due.is_past(now) {
            Beat::Calm(due)
        } else if self.rest.is_past(now) {
            Beat::Ask
        } else {
            Beat::Calm(self.rest)
        }
    }
}
