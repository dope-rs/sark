use std::{cell, rc};

/// what shares are taken from, made for the first of them
type Sum = cell::OnceCell<rc::Rc<cell::Cell<u64>>>;

/// the bodies of one connection that may lie here with more than a window
#[derive(Debug, Default)]
pub struct Pile {
    /// those that are kept until they are whole: they stand without their share
    whole: Sum,
    /// those that a page reads as they come: they go on without, so they never stand in front of a whole one
    ahead: Sum,
}

impl Pile {
    /// so much of a body may come before anybody is asked for a share
    pub const FREE: u64 = 64 << 10;
    /// what all shares of one kind make together
    pub const MOST: u64 = 8 << 20;
    /// the share of a page that reads its body as it comes
    pub const AHEAD: u64 = Self::MOST / 8;

    /// what those that are kept whole have taken
    pub fn held(&self) -> u64 {
        self.whole.get().map_or(0, |sum| sum.get())
    }

    /// one alone always, more of them within the budget
    pub const fn fits(held: u64, need: u64) -> bool {
        held == 0 || held.saturating_add(need) <= Self::MOST
    }

    /// for a body that is kept until it is whole
    pub fn take(&self, need: u64) -> Option<crate::Share> {
        Self::share(&self.whole, need)
    }

    /// for a body that a page reads as it comes
    pub(super) fn lend(&self, need: u64) -> Option<crate::Share> {
        Self::share(&self.ahead, need)
    }

    fn share(sum: &Sum, need: u64) -> Option<crate::Share> {
        let sum = sum.get_or_init(rc::Rc::default);
        let held = sum.get();
        if !Self::fits(held, need) {
            return None;
        }
        sum.set(held.saturating_add(need));
        Some(crate::Share {
            sum: rc::Rc::clone(sum),
            need,
        })
    }
}
