use o3::depot::map::{compact, compact::Access as _};

use crate::payload::compress::dynamic::{Field, hash};

pub(super) mod raw;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error(compact::Error);

pub(super) struct Search<'field, Q: compact::raw::Query, const N: usize> {
    entries: compact::raw::Iter<Q>,
    field: [&'field [u8]; N],
    retained: usize,
}

impl<'field, Q: compact::raw::Query, const N: usize> Search<'field, Q, N> {
    pub(super) fn new(owner: Q, hash: u64, field: [&'field [u8]; N], retained: usize) -> Self {
        let entries = if retained == 0 {
            compact::raw::Iter::empty(owner, hash)
        } else {
            owner.scan(hash)
        };
        Self {
            entries,
            field,
            retained,
        }
    }
}

impl<'a, Q, const N: usize> Iterator for Search<'_, Q, N>
where
    Q: compact::raw::Query<Item = (usize, Field<'a>)>,
{
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        for (relative, entry) in self.entries.by_ref() {
            if relative < self.retained
                && [entry.name, entry.value]
                    .into_iter()
                    .zip(self.field)
                    .all(|(actual, expected)| actual.is_equal(expected))
            {
                return Some(relative);
            }
        }
        None
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::payload::compress::dynamic) enum Key {
    Name,
    Exact,
}

impl Key {
    /// The key domain selected by a two-phase adapter's compile-time stage.
    pub(in crate::payload::compress::dynamic) const fn staged<const N: usize>() -> Self {
        if N == 0 { Self::Name } else { Self::Exact }
    }

    /// This domain's component of one record digest.
    pub(in crate::payload::compress::dynamic) fn of(self, digest: hash::Digest) -> u64 {
        match self {
            Self::Name => digest.name(),
            Self::Exact => digest.exact(),
        }
    }
}

/// The name and exact-field directories of one bounded arena.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct State {
    name: compact::Layout,
    exact: compact::Layout,
}

impl State {
    pub(super) fn new(entries: usize, start: usize) -> Result<(Self, usize), Error> {
        let (name, start) = compact::Layout::try_new(entries, start).map_err(Error)?;
        let (exact, end) = compact::Layout::try_new(entries, start).map_err(Error)?;
        Ok((Self { name, exact }, end))
    }

    pub(super) const fn layout(self, key: Key) -> compact::Layout {
        match key {
            Key::Name => self.name,
            Key::Exact => self.exact,
        }
    }

    pub(super) fn byte(self, offset: usize) -> u8 {
        self.name.byte(offset).max(self.exact.byte(offset))
    }
}
