use crate::server::{config::Call, runtime::state::Connection};
use o3::depot::index::{self, set};
use sark_h2::conn::event;

#[repr(u8)]
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(in crate::server) enum Kind {
    Protocol,
    #[default]
    Semantic,
    Output,
}

impl Kind {
    pub(in crate::server) const fn next(self) -> Self {
        match self {
            Self::Protocol => Self::Semantic,
            Self::Semantic => Self::Output,
            Self::Output => Self::Protocol,
        }
    }
}

#[derive(Default)]
pub(in crate::server) struct Schedule {
    pub(in crate::server) waiting: usize,
    pub(in crate::server) retries: usize,
    retry_next: bool,
    pub(in crate::server) plane: Kind,
}

impl Schedule {
    pub(in crate::server) fn next<E: event::Evidence>(
        &mut self,
        readyset: &set::State<Call, usize, 3>,
        native: &Connection<'_, E>,
    ) -> Option<Kind> {
        let mut plane = self.plane;
        for _ in 0..3 {
            let next = plane.next();
            let ready = match plane {
                Kind::Protocol => native.has_event(),
                Kind::Semantic => !readyset.get::<0>().is_empty(),
                Kind::Output => !readyset.get::<1>().is_empty() || self.blocked(readyset).is_some(),
            };
            if ready {
                self.plane = next;
                return Some(plane);
            }
            plane = next;
        }
        None
    }

    pub(in crate::server) fn released(&mut self, capacity: usize) {
        self.retries = capacity;
        self.retry_next = true;
    }

    pub(in crate::server) fn blocked<'a>(
        &self,
        readyset: &'a set::State<Call, usize, 3>,
    ) -> Option<set::Entry<&'a set::State<Call, usize, 3>, Call, usize, 3>> {
        let plane = readyset.get::<2>();
        if self.retries == 0 || plane.is_empty() {
            return None;
        }
        let tail = readyset.capacity() - self.waiting;
        if let Some(entry) = plane.find(index::Ordinal::new(self.waiting))
            && entry.index().raw() - self.waiting < self.retries.min(tail)
        {
            return Some(entry);
        }
        if self.retries <= tail {
            return None;
        }
        match plane.find(index::Ordinal::new(0)) {
            Some(entry) if entry.index().raw() < self.retries - tail => Some(entry),
            _ => None,
        }
    }

    pub(in crate::server) fn output<'a>(
        &mut self,
        readyset: &'a set::State<Call, usize, 3>,
    ) -> Option<set::Entry<&'a set::State<Call, usize, 3>, Call, usize, 3>> {
        let blocked = self.blocked(readyset);
        let ready = if self.retry_next && blocked.is_some() {
            None
        } else {
            set::Entry::take_front(readyset, set::Id::at::<1>())
        };
        match ready {
            Some(entry) => {
                self.retry_next = true;
                Some(entry.into_entry())
            }
            None => {
                let entry = blocked?;
                self.retry_next = false;
                let index = entry.index().raw();
                let rows = if index >= self.waiting {
                    index - self.waiting + 1
                } else {
                    readyset.capacity() - self.waiting + index + 1
                };
                self.retries -= rows;
                entry.clear(set::Id::at::<2>());
                let next = index + 1;
                self.waiting = if next == readyset.capacity() { 0 } else { next };
                Some(entry)
            }
        }
    }
}
