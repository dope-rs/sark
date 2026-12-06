use core::{num::NonZero, ops};

use crate::request::Target;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Order {
        start: usize,
        end: usize,
    },
    Overflow {
        start: usize,
        len: usize,
    },
    Bounds {
        start: usize,
        len: usize,
    },
    Shift {
        start: usize,
        len: usize,
        base: usize,
    },
}

/// Compact byte range into one retained wire owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    start_plus_one: NonZero<u32>,
    len: u32,
}

impl Span {
    pub(crate) const fn from_target(target: Target) -> Self {
        Self::pack(target.start(), target.len)
    }

    pub fn checked(start: usize, len: usize) -> Result<Self, Error> {
        let Some(end) = start.checked_add(len) else {
            return Err(Error::Overflow { start, len });
        };
        Self::from_bounds(start..end, len)
    }

    /// Retains a range that begins at the start of its block.
    ///
    /// The request line measures its method before every target it admits, so
    /// the method range is the block prefix and its start needs no proof.
    pub(crate) const fn from_start(len: u32) -> Self {
        Self::pack(0, len)
    }

    pub fn from_range(range: ops::Range<usize>) -> Result<Self, Error> {
        let Some(len) = range.end.checked_sub(range.start) else {
            return Err(Error::Order {
                start: range.start,
                end: range.end,
            });
        };
        Self::from_bounds(range, len)
    }

    fn from_bounds(range: ops::Range<usize>, len: usize) -> Result<Self, Error> {
        if range.start >= u32::MAX as usize || range.end > u32::MAX as usize {
            return Err(Error::Bounds {
                start: range.start,
                len,
            });
        }
        Ok(Self::pack(range.start, len as u32))
    }

    pub const fn start(self) -> usize {
        (self.start_plus_one.get() - 1) as usize
    }

    pub const fn len(self) -> usize {
        self.len as usize
    }

    pub const fn is_empty(self) -> bool {
        self.len == 0
    }

    pub const fn end(self) -> usize {
        self.start() + self.len()
    }

    /// The range moved to a successor start its owner's growth check admitted.
    ///
    /// `start` is the value that check produced, so the move consumes
    /// the bounded start instead of re-deriving the bound that admitted it.
    pub(crate) const fn shifted_to(self, start: NonZero<u32>) -> Self {
        Self {
            start_plus_one: start,
            len: self.len,
        }
    }

    pub fn get(self, input: &[u8]) -> Option<&[u8]> {
        input.get(self.start()..self.end())
    }

    pub fn shifted(self, base: usize) -> Result<Self, Error> {
        let start = self.start();
        let len = self.len();
        if let Some(shifted) = base.checked_add(start)
            && let Ok(span) = Self::checked(shifted, len)
        {
            Ok(span)
        } else {
            Err(Error::Shift { start, len, base })
        }
    }

    /// Stores the bounds admitted by the caller without another failure path.
    pub(super) const fn pack(start: usize, len: u32) -> Self {
        Self {
            start_plus_one: NonZero::<u32>::MIN.saturating_add(start as u32),
            len,
        }
    }
}

impl Default for Span {
    fn default() -> Self {
        Self::from_start(0)
    }
}

const _: () = {
    assert!(core::mem::size_of::<Span>() == 8);
    assert!(core::mem::size_of::<Option<Span>>() == 8);
};
