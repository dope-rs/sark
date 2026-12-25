use crate::cache;
use dope::timer;
use o3::{
    data::{line, map},
    proof::{outcome, range},
};
use sark::reply;
use std::{borrow, cell, hash};

mod key;
mod sum;
mod text;

pub(crate) use key::Key;
pub(crate) use sum::Seed;
pub(crate) use text::Text;

const ENDED: usize = 2;
const LEAST: u32 = 8;
/// rows that one asker may pass by of many; of few all of them
const LOOKS: u32 = 64;

/// what is held by its key: a text until its end, a file until something is said of it
pub(crate) trait Kept {
    /// is it still what its key stands for
    fn is_good(&self, now: timer::Tick) -> bool;
    /// is it on its way to somebody, so that nothing is free when it goes
    fn is_out(&self) -> bool;
    /// what it takes of memory beside its texts, which count for themselves
    fn weight(&self) -> usize;
}

struct Weight(usize);

impl hash::Hasher for Weight {
    fn write(&mut self, bytes: &[u8]) {
        self.0 += bytes.len() + size_of::<Vec<u8>>();
    }

    fn finish(&self) -> u64 {
        self.0 as u64
    }
}

struct Row<K, V> {
    key: K,
    value: V,
    /// it was found since the hand came by
    is_used: cell::Cell<bool>,
    at: line::Key<key::Tag>,
}

/// what is held by its key, all in so many bytes, wherever its texts are; what nobody found again goes first
pub(crate) struct Rows<K, V> {
    seed: cache::Seed,
    chart: map::Chart<key::Tag, Row<K, V>>,
    line: line::Line<key::Tag, 0>,
    free: line::Stack<key::Tag, 0>,
    tags: line::Rows<key::Tag, 1>,
    limit: u32,
    room: reply::Store,
}

impl<K, V> Rows<K, V> {
    pub(crate) fn new(most: usize) -> Self {
        use o3::store::layout::Starved;
        Self {
            seed: cache::Seed::default(),
            chart: Starved::settle(map::Chart::new(range::Fitted::fixed::<0>())),
            line: line::Line::BLANK,
            free: line::Stack::BLANK,
            tags: line::Rows::BLANK,
            limit: 0,
            room: reply::Store::new(most),
        }
    }

    const fn index(limit: u32) -> usize {
        let cell = size_of::<Option<(key::Tag, Row<K, V>)>>();
        limit as usize * (2 * cell + 2 * size_of::<key::Tag>())
    }

    fn oldest(&mut self) -> Option<map::Occupied<'_, key::Tag, Row<K, V>>> {
        self.chart.find(&self.tags[self.line.front()?])
    }

    fn grow(&mut self) -> Result<(), outcome::Depleted> {
        let limit = self.limit.saturating_mul(2).max(LEAST);
        let new = Self::index(limit);
        if new > self.room.most / 2 || !self.room.is_free(new) {
            return Err(outcome::Depleted);
        }
        let count = range::Fitted::try_new(limit).map_err(|_many| outcome::Depleted)?;
        let mut chart = map::Chart::new(count).map_err(|_starved| outcome::Depleted)?;
        for (_, tag) in self.line.iter(&self.tags) {
            if let Some(held) = self.chart.find(tag)
                && let Ok(map::Entry::Vacant(offer)) = chart.entry(*tag)
            {
                offer.insert(held.take().1);
            }
        }
        self.tags.reserve((limit - self.limit) as usize);
        self.room.size += new;
        self.room.size -= Self::index(self.limit);
        self.chart = chart;
        self.limit = limit;
        Ok(())
    }
}

impl<K: Eq + hash::Hash, V: Kept> Rows<K, V> {
    #[inline]
    pub(crate) fn key<Q: hash::Hash>(&self, own: Q) -> Key<Q> {
        Key::new(&self.seed, own)
    }

    /// what a row takes beside its texts
    fn weight(key: &K, value: &V) -> usize {
        use std::mem::needs_drop;
        let mut held = Weight(0);
        if needs_drop::<K>() {
            key.hash(&mut held);
        }
        held.0 + value.weight()
    }

    /// room for so much more: the oldest go, but those that were found again or are on their way are passed by once
    fn make(&mut self, more: usize) {
        let all = self.line.len();
        let mut left = if all > 4 * LOOKS { LOOKS } else { all };
        while !self.room.is_free(more)
            && let Some(at) = self.line.front()
        {
            let row = self.oldest();
            let [is_used, is_out] = row.map_or([false; 2], |mut held| {
                let row = held.get();
                [row.is_used.take(), row.value.is_out()]
            });
            if left > 0 && (is_used || is_out) {
                self.line.renew(&mut self.tags, at);
                left -= 1;
            } else if is_out {
                break;
            } else {
                self.drop();
            }
        }
    }

    /// a text takes its place here, or is its asker's own if there is none or if it would want half of all
    pub(crate) fn shelve(&mut self, text: Vec<u8>) -> reply::Load {
        let size = text.capacity();
        if size < self.room.most / 2 {
            self.make(size);
            if self.room.is_free(size) {
                return reply::Load::Shelf(self.room.shelve(text).into());
            }
        }
        text.into()
    }

    /// room for a text that is read into it; none if what is on its way leaves none
    pub(crate) fn room(&mut self, size: usize) -> Option<reply::Made> {
        self.make(size);
        let is_free = self.room.is_free(size);
        is_free.then(|| self.room.shelve(Vec::with_capacity(size)))
    }

    #[inline]
    pub(crate) fn find<Q>(&self, key: Key<&Q>, now: timer::Tick) -> Option<&V>
    where
        K: borrow::Borrow<Q>,
        Q: Eq + ?Sized,
    {
        let row = self.chart.seek(&key.tag)?;
        if row.key.borrow() != key.own || !row.value.is_good(now) {
            return None;
        }
        row.is_used.set(true);
        Some(&row.value)
    }

    pub(crate) fn keep(&mut self, key: Key<K>, value: V, now: timer::Tick) {
        let Key { own: key, tag } = key;
        for _ in 0..ENDED {
            let Some(mut held) = self.oldest() else { break };
            if held.get().value.is_good(now) {
                break;
            }
            let (_, row) = held.take();
            self.lose(row);
        }
        if !value.is_good(now) {
            return;
        }
        if self.line.len() == self.limit && self.grow().is_err() {
            self.drop();
        }
        let size = Self::weight(&key, &value);
        self.make(size);
        if !self.room.is_free(size) {
            return;
        }
        if let Ok(room) = self.free.room(&mut self.tags)
            && let Ok(place) = self.chart.entry(tag)
        {
            let at = room.push(tag);
            let row = Row {
                key,
                value,
                is_used: cell::Cell::new(false),
                at,
            };
            match place {
                map::Entry::Vacant(offer) => {
                    offer.insert(row);
                }
                map::Entry::Occupied(mut held) => {
                    use std::mem::replace;
                    let old = replace(held.get(), row);
                    self.free.take(&mut self.line, &mut self.tags, old.at);
                    self.room.size -= Self::weight(&old.key, &old.value);
                }
            }
            self.line.push_back(&mut self.tags, at);
            self.room.size += size;
        }
    }

    pub(crate) fn remove(&mut self, key: &Key<K>) {
        if let Some(mut held) = self.chart.find(&key.tag)
            && held.get().key == key.own
        {
            let (_, row) = held.take();
            self.lose(row);
        }
    }

    pub(crate) fn clear(&mut self) {
        while !self.line.is_empty() {
            self.drop();
        }
    }

    fn drop(&mut self) {
        if let Some(held) = self.oldest() {
            let (_, row) = held.take();
            self.lose(row);
        }
    }

    fn lose(&mut self, row: Row<K, V>) {
        self.free.take(&mut self.line, &mut self.tags, row.at);
        self.room.size -= Self::weight(&row.key, &row.value);
    }
}
