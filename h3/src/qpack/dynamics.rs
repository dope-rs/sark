use dynamic::{hash, insert, mode, plan, table};
use o3::{alloc, depot::heap::packed};
use sark_core::http::payload::compress::dynamic::{self, Field};

use crate::qpack::{self, ledger};

pub(super) struct Table<M: mode::Kind = mode::Staged> {
    entries: table::Table<M>,
    core: Core,
}

pub(super) struct Core {
    max_capacity: u64,
    insert_count: u64,
}

#[derive(Clone, Copy)]
pub(super) struct View<'a, M: mode::Kind = mode::Staged> {
    entries: table::View<'a, M>,
    core: &'a Core,
}

/// Exact failure while changing a bounded dynamic table capacity.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Capacity {
    Maximum { requested: usize, maximum: usize },
    Protected { requested: usize, minimum: usize },
}

/// Exact dynamic-reference rejection while decoding a field section.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Reference {
    Required {
        absolute: u64,
        required: qpack::Reference,
    },
    PreBase {
        base: u64,
        relative: u64,
    },
    PostBase {
        base: u64,
        relative: u64,
    },
    Future {
        absolute: u64,
        inserted: u64,
    },
    Evicted {
        absolute: u64,
        inserted: u64,
        resident: usize,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Error {
    Reference { relative: u64, len: usize },
    Count { current: u64 },
    Insert(insert::Error),
}

impl From<insert::Error> for Error {
    fn from(error: insert::Error) -> Self {
        Self::Insert(error)
    }
}

impl<M: mode::Kind> Table<M> {
    pub(super) fn from_table(entries: table::Table<M>, max: usize) -> Self {
        Self {
            core: Core {
                max_capacity: max.min(entries.capacity()) as u64,
                insert_count: 0,
            },
            entries,
        }
    }

    pub(super) const fn view(&self) -> View<'_, M> {
        self.core.view(self.entries.view())
    }
}

impl Core {
    pub(super) const fn view<'a, M: mode::Kind>(
        &'a self,
        entries: table::View<'a, M>,
    ) -> View<'a, M> {
        View {
            entries,
            core: self,
        }
    }

    fn maximum(&self, storage: usize) -> usize {
        self.max_capacity.min(storage as u64) as usize
    }

    pub(super) fn check_limit(&self, capacity: usize, storage: usize) -> Result<(), Capacity> {
        let maximum = self.maximum(storage);
        if capacity > maximum {
            return Err(Capacity::Maximum {
                requested: capacity,
                maximum,
            });
        }
        Ok(())
    }

    pub(super) fn next(&self) -> Result<u64, Error> {
        self.insert_count.checked_add(1).ok_or(Error::Count {
            current: self.insert_count,
        })
    }

    pub(super) fn commit(&mut self, next: u64) {
        self.insert_count = next;
    }

    pub(super) fn duplicate(
        &mut self,
        mut entries: table::Edit<'_, mode::Staged>,
        relative: u64,
    ) -> Result<(), Error> {
        let len = entries.entry_count();
        if relative >= len as u64 {
            return Err(Error::Reference { relative, len });
        }
        let next = self.next()?;
        entries.duplicate(relative as usize)?;
        self.commit(next);
        Ok(())
    }
}

impl Table<mode::Direct> {
    pub(super) fn try_new(
        plan: plan::Plan<mode::Direct>,
        max: usize,
        seed: hash::Seed,
    ) -> Result<Self, alloc::Error> {
        Ok(Self::from_table(plan.try_table(max, seed)?, max))
    }

    pub(super) fn allow(&mut self, maximum: u64) {
        self.core.max_capacity = maximum;
    }

    pub(super) fn maximum(&self) -> usize {
        self.core.maximum(self.entries.capacity())
    }

    pub(super) fn parts(&mut self) -> (&mut table::Table<mode::Direct>, &mut u64, u64) {
        (
            &mut self.entries,
            &mut self.core.insert_count,
            self.core.max_capacity,
        )
    }

    pub(super) fn check_floor(
        &self,
        capacity: usize,
        ledger: &packed::Store<ledger::Id>,
        received: u64,
    ) -> Result<(), Capacity> {
        self.core.check_limit(capacity, self.entries.capacity())?;
        if self.entries.current_size() <= capacity {
            return Ok(());
        }
        let count = self.core.insert_count - ledger::floor(ledger, received);
        let minimum = self
            .entries
            .newest_size(count.try_into().unwrap_or(usize::MAX));
        if minimum > capacity {
            return Err(Capacity::Protected {
                requested: capacity,
                minimum,
            });
        }
        Ok(())
    }

    pub(super) fn set_limit(&mut self, capacity: usize) {
        self.entries.edit().set_limit(capacity);
    }
}

impl Table<mode::Staged> {
    pub(super) fn into_parts(self) -> (table::Table<mode::Staged>, Core) {
        (self.entries, self.core)
    }
}

impl<'a, M: mode::Kind> View<'a, M> {
    pub(super) fn capacity(self) -> usize {
        self.entries.max_size()
    }

    pub(super) fn max_entries(self) -> u64 {
        self.core.max_capacity / 32
    }

    pub(super) fn insert_count(self) -> u64 {
        self.core.insert_count
    }

    fn resolve(self, required: qpack::Reference, absolute: u64) -> Result<Field<'a>, Reference> {
        if absolute >= required.required().get() {
            return Err(Reference::Required { absolute, required });
        }
        if absolute >= self.core.insert_count {
            return Err(Reference::Future {
                absolute,
                inserted: self.core.insert_count,
            });
        }
        let relative = self.core.insert_count - absolute - 1;
        let Ok(index) = usize::try_from(relative) else {
            return Err(Reference::Evicted {
                absolute,
                inserted: self.core.insert_count,
                resident: self.entries.entry_count(),
            });
        };
        self.entries.field(index).ok_or(Reference::Evicted {
            absolute,
            inserted: self.core.insert_count,
            resident: self.entries.entry_count(),
        })
    }

    pub(super) fn pre_base(
        self,
        required: qpack::Reference,
        base: u64,
        relative: u64,
    ) -> Result<Field<'a>, Reference> {
        let absolute = base
            .checked_sub(relative)
            .and_then(|value| value.checked_sub(1))
            .ok_or(Reference::PreBase { base, relative })?;
        self.resolve(required, absolute)
    }

    pub(super) fn post_base(
        self,
        required: qpack::Reference,
        base: u64,
        relative: u64,
    ) -> Result<Field<'a>, Reference> {
        let absolute = base
            .checked_add(relative)
            .ok_or(Reference::PostBase { base, relative })?;
        self.resolve(required, absolute)
    }
}

const _: () = {
    assert!(usize::BITS <= u64::BITS);
    assert!(core::mem::size_of::<Capacity>() <= 3 * core::mem::size_of::<usize>());
    assert!(core::mem::size_of::<Reference>() <= 4 * core::mem::size_of::<usize>());
};
