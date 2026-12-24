use dope_manifold::io;

/// what may still come of a body
#[derive(Clone, Copy)]
pub(crate) enum Size {
    Told(u64),
    Most(usize),
}

impl Size {
    pub(crate) const fn new(told: Option<u64>, most: usize) -> Self {
        match told {
            Some(told) => Self::Told(told),
            None => Self::Most(most),
        }
    }

    pub(crate) const fn is_whole(self, count: usize) -> bool {
        match self {
            Self::Told(told) => told == count as u64,
            Self::Most(most) => count <= most,
        }
    }

    pub(crate) const fn most(self) -> usize {
        match self {
            Self::Told(told) => told as usize,
            Self::Most(most) => most,
        }
    }

    /// what comes at the most beside what is held, one byte more than it may be shows that it is too long
    pub(crate) const fn left(self, held: u64) -> u64 {
        match self {
            Self::Told(told) => told,
            Self::Most(most) => (most as u64).saturating_add(1).saturating_sub(held),
        }
    }

    /// behind a part of so many bytes its peer may have much more: its length says so, or a frame that could be no longer
    pub(crate) fn tell(self, seen: &io::Seen<'_, '_>, part: u32) {
        use crate::{GRANT, Settings};
        // what a connection may always send
        const FIRST: u64 = 8 << 10;
        let left = match self {
            Self::Told(left) => left,
            Self::Most(_) if part == Settings::INITIAL.frame => GRANT.into(),
            Self::Most(_) => return,
        };
        if left > FIRST {
            seen.tell(left);
        }
    }

    pub(crate) fn less(self, count: usize, is_last: bool) -> Result<Self, crate::Code> {
        let Self::Told(told) = self else {
            return Ok(self);
        };
        match told.checked_sub(count as u64) {
            Some(left) if left == 0 || !is_last => Ok(Self::Told(left)),
            _ => Err(crate::Code::Protocol),
        }
    }
}
