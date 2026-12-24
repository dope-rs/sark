use std::{collections, num};

/// a stream that is newer than all others of its connection
#[derive(Clone, Copy)]
pub(crate) struct Fresh(num::NonZeroU32);

impl Fresh {
    pub(crate) const fn new(stream: num::NonZeroU32, last: u32) -> Option<Self> {
        if stream.get() > last {
            Some(Self(stream))
        } else {
            None
        }
    }

    pub(crate) const fn get(self) -> num::NonZeroU32 {
        self.0
    }
}

/// what each open stream has, in the order of the streams
pub(crate) struct Line<T>(collections::VecDeque<(num::NonZeroU32, T)>);

impl<T> Default for Line<T> {
    fn default() -> Self {
        Self(collections::VecDeque::new())
    }
}

impl<T> Line<T> {
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn clear(&mut self) {
        self.0.clear();
    }

    /// where a stream stands, and what it has
    #[inline(always)]
    pub(crate) fn find(&self, stream: num::NonZeroU32) -> Option<(usize, &T)> {
        let first = self.0.front()?;
        if first.0 == stream {
            return Some((0, &first.1));
        }
        let at = self.0.binary_search_by_key(&stream, |row| row.0).ok()?;
        Some((at, &self.0.get(at)?.1))
    }

    /// which stream stands there, and what it has
    pub(crate) fn at(&mut self, at: usize) -> Option<(num::NonZeroU32, &mut T)> {
        let (stream, own) = self.0.get_mut(at)?;
        Some((*stream, own))
    }

    pub(crate) fn get_mut(&mut self, at: usize) -> Option<&mut T> {
        Some(&mut self.0.get_mut(at)?.1)
    }

    #[inline(always)]
    pub(crate) fn push(&mut self, stream: Fresh, own: T) {
        self.0.push_back((stream.get(), own));
    }

    /// behind all streams before it
    pub(crate) fn enter(&mut self, stream: num::NonZeroU32, own: T) {
        let at = self.0.partition_point(|row| row.0 < stream);
        self.0.insert(at, (stream, own));
    }

    /// the even number behind a stream: no peer can name it, and its place stays right
    pub(crate) fn hide(&mut self, stream: num::NonZeroU32) -> num::NonZeroU32 {
        let next = stream.saturating_add(1);
        if let Some((at, _)) = self.find(stream)
            && let Some(row) = self.0.get_mut(at)
        {
            row.0 = next;
        }
        next
    }

    /// it is over, and most are in their order
    #[inline(always)]
    pub(crate) fn take(&mut self, at: usize) -> Option<(num::NonZeroU32, T)> {
        if at == 0 {
            self.0.pop_front()
        } else {
            self.0.remove(at)
        }
    }

    /// what a stream had, whose place is taken
    pub(crate) fn remove(&mut self, stream: num::NonZeroU32) -> Option<T> {
        let (at, _) = self.find(stream)?;
        Some(self.take(at)?.1)
    }

    pub(crate) fn last(&mut self) -> Option<&mut T> {
        Some(&mut self.0.back_mut()?.1)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &(num::NonZeroU32, T)> {
        self.0.iter()
    }

    pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = (num::NonZeroU32, &mut T)> {
        self.0.iter_mut().map(|(stream, own)| (*stream, own))
    }
}
