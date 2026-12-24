use crate::line;
use dope::{timer, wake};
use dope_manifold::io;
use std::num;

mod wait;

pub(crate) use wait::{Held, Parts, Wait};

/// the requests that have no row yet, because their body has not come
pub struct Waits<H> {
    pub(crate) line: crate::Line<Wait<H>>,
    due: timer::Due,
    /// one of them stands because the pile has no room for it
    pub(crate) is_short: bool,
    /// the box of a request that is over, for the next whose body comes in parts
    pub(crate) spare: Option<Box<Parts>>,
}

/// nothing in it is ever pinned: it stays in its box for its memory
impl<H> Unpin for Waits<H> {}

impl<H> Default for Waits<H> {
    fn default() -> Self {
        Self {
            line: crate::Line::default(),
            due: timer::Due::NONE,
            is_short: false,
            spare: None,
        }
    }
}

impl<H> Waits<H> {
    /// nobody waits any more
    pub(crate) fn over(&mut self) {
        self.line.clear();
        self.is_short = false;
    }

    #[inline(always)]
    pub(crate) fn push(&mut self, stream: line::Fresh, wait: Wait<H>, limit: timer::Span) {
        if self.line.is_empty() {
            self.due = wait.since.after(limit);
        }
        self.line.push(stream, wait);
    }

    /// room that came back goes to those who stand, the oldest first
    #[cold]
    pub(crate) fn share(&mut self, pile: &sark::Pile, wake: wake::Wake<'_>, now: timer::Tick) {
        let mut is_fed = false;
        for (_, wait) in self.line.iter_mut() {
            if !wait.is_short() {
                continue;
            }
            if !wait.is_ready(pile, now) {
                break;
            }
            is_fed = true;
        }
        if is_fed {
            wake.wake();
        }
    }

    /// those who have room now hear how much more they may send
    #[cold]
    pub(crate) fn feed<B>(
        &mut self,
        pile: &sark::Pile,
        space: &mut io::Space<'_, B>,
    ) -> Result<(), io::Stall<B>> {
        for (stream, wait) in self.line.iter_mut() {
            if wait.is_short() {
                return Ok(());
            }
            if let Some(more) = wait.lacks(pile) {
                use crate::Frame;
                space.put(&Frame::window(Some(stream), more))?;
                wait.give(more);
            }
        }
        self.is_short = false;
        Ok(())
    }

    /// no body is late before it, nor one that comes in later
    pub(crate) fn due(&self) -> timer::Due {
        if self.line.is_empty() {
            timer::Due::NONE
        } else {
            self.due
        }
    }

    /// the first whose body has not moved for so long
    pub(crate) fn late(&mut self, now: timer::Tick, limit: timer::Span) -> Option<num::NonZeroU32> {
        if !self.due().is_past(now) {
            return None;
        }
        self.due = now.after(limit);
        for (stream, wait) in self.line.iter() {
            let due = wait.due(limit);
            self.due = self.due.min(due);
            if due.is_past(now) {
                return Some(*stream);
            }
        }
        None
    }
}
