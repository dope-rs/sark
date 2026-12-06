use o3::depot::map::{compact, compact::Access as _};

use crate::{field::metadata::map::record::Span, payload::compress::dynamic::hash};

pub(super) mod raw;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error(compact::Error);

pub(super) struct Search<'field, S, const N: usize> {
    pub(super) source: S,
    field: [&'field [u8]; N],
    pub(super) retained: usize,
}

impl<'field, S, const N: usize> Search<'field, S, N> {
    pub(super) fn new(source: S, field: [&'field [u8]; N], retained: usize) -> Self {
        Self {
            source,
            field,
            retained,
        }
    }

    pub(super) fn matches(self, hash: u64) -> impl Iterator<Item = usize>
    where
        Self: compact::raw::Query<Item = Option<usize>>,
    {
        let entries = if self.retained == 0 {
            compact::raw::Iter::empty(self, hash)
        } else {
            self.scan(hash)
        };
        entries.flatten()
    }

    pub(super) fn compare(&self, relative: usize, spans: [Span<'_>; N]) -> Option<usize> {
        spans
            .into_iter()
            .zip(self.field)
            .all(|(span, field)| span.is_equal(field))
            .then_some(relative)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::payload::compress::dynamic) enum Key {
    Name,
    Exact,
}

impl Key {
    /// Selects the directory for a name or a name-value pair.
    pub(in crate::payload::compress::dynamic) const fn fields<const N: usize>() -> Self {
        if N == 1 { Self::Name } else { Self::Exact }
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
