use crate::server::config::Call;
use o3::depot::index::{self, set};

#[repr(u8)]
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(in crate::server) enum Kind {
    #[default]
    Protocol,
    Semantic,
    Output,
}

impl Kind {
    pub(in crate::server::runtime) const fn next(self) -> Self {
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
    pub(in crate::server) fn released(&mut self, capacity: usize) {
        self.retries = capacity;
        self.retry_next = true;
    }

    pub(in crate::server) fn blocked<'a>(
        &self,
        readiness: &'a set::State<Call, usize, 3>,
    ) -> Option<set::Entry<&'a set::State<Call, usize, 3>, Call, usize, 3>> {
        let plane = readiness.get::<2>();
        if self.retries == 0 || plane.is_empty() {
            return None;
        }
        let tail = readiness.capacity() - self.waiting;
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
        readiness: &'a set::State<Call, usize, 3>,
    ) -> Option<set::Entry<&'a set::State<Call, usize, 3>, Call, usize, 3>> {
        let blocked = self.blocked(readiness);
        let ready = if self.retry_next && blocked.is_some() {
            None
        } else {
            set::Entry::take_front(readiness, set::Id::at::<1>())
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
                    readiness.capacity() - self.waiting + index + 1
                };
                self.retries -= rows;
                entry.clear(set::Id::at::<2>());
                let next = index + 1;
                self.waiting = if next == readiness.capacity() {
                    0
                } else {
                    next
                };
                Some(entry)
            }
        }
    }
}
