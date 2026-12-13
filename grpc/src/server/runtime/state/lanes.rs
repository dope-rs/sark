use crate::server::{BLOCKED, Marked, OUTPUT, Ready, SEMANTIC};
use o3::depot::index::{self, set};

#[repr(u8)]
#[derive(Clone, Copy, Default)]
pub(in crate::server) enum Kind<T = ()> {
    Protocol,
    #[default]
    Semantic,
    Output(T),
}

impl Kind {
    const fn next(self) -> Self {
        match self {
            Self::Protocol => Self::Semantic,
            Self::Semantic => Self::Output(()),
            Self::Output(()) => Self::Protocol,
        }
    }
}

#[derive(Default)]
pub(in crate::server) struct Schedule {
    waiting: usize,
    retries: usize,
    retry_next: bool,
    plane: Kind,
}

impl Schedule {
    pub(in crate::server) fn next<'a>(
        &mut self,
        readyset: &'a Marked,
        protocol: bool,
    ) -> Option<Kind<Option<Ready<'a>>>> {
        let mut plane = self.plane;
        for _ in 0..3 {
            let next = plane.next();
            let ready = match plane {
                Kind::Protocol => protocol.then_some(Kind::Protocol),
                Kind::Semantic => (!readyset.is_empty(SEMANTIC)).then_some(Kind::Semantic),
                Kind::Output(()) if !readyset.is_empty(OUTPUT) => Some(Kind::Output(None)),
                Kind::Output(()) => self.blocked(readyset).map(|row| Kind::Output(Some(row))),
            };
            if let Some(ready) = ready {
                self.plane = next;
                return Some(ready);
            }
            plane = next;
        }
        None
    }

    pub(in crate::server) fn released(&mut self, capacity: usize) {
        self.retries = capacity;
        self.retry_next = true;
    }

    pub(in crate::server) fn blocked<'a>(&self, readyset: &'a Marked) -> Option<Ready<'a>> {
        if self.retries == 0 || readyset.is_empty(BLOCKED) {
            return None;
        }
        let tail = readyset.capacity() - self.waiting;
        if let Some(entry) = readyset.find(BLOCKED, index::Ordinal::new(self.waiting))
            && entry.index().raw() - self.waiting < self.retries.min(tail)
        {
            return Some(entry);
        }
        if self.retries <= tail {
            return None;
        }
        match readyset.find(BLOCKED, index::Ordinal::new(0)) {
            Some(entry) if entry.index().raw() < self.retries - tail => Some(entry),
            _ => None,
        }
    }

    pub(in crate::server) fn output<'a>(
        &mut self,
        readyset: &'a Marked,
        retry: Option<Ready<'a>>,
    ) -> Option<Ready<'a>> {
        let entry = match retry {
            Some(entry) => entry,
            None if self.retry_next
                && let Some(entry) = self.blocked(readyset) =>
            {
                entry
            }
            None => {
                let ready = set::Entry::take_front(readyset, OUTPUT)?;
                self.retry_next = true;
                return Some(ready.into_entry());
            }
        };
        self.retry_next = false;
        let index = entry.index().raw();
        let rows = if index >= self.waiting {
            index - self.waiting + 1
        } else {
            readyset.capacity() - self.waiting + index + 1
        };
        self.retries -= rows;
        entry.clear(BLOCKED);
        let next = index + 1;
        self.waiting = if next == readyset.capacity() { 0 } else { next };
        Some(entry)
    }
}
