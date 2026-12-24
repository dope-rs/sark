use dope::timer;
use o3::{
    data::{line, map},
    proof::{outcome, range},
};
use sark::reply;
use std::{hash, rc};

mod key;

pub(crate) use key::Key;

const ENDED: usize = 2;
const LEAST: u32 = 8;
/// texts that one asker may find on their way and pass by
const LOOKS: u32 = 64;
const HEAD: usize = 16;
const MORE: usize = size_of::<Vec<u8>>() + 2 * size_of::<usize>() + 2 * HEAD;

struct Weight(usize);

impl hash::Hasher for Weight {
    fn write(&mut self, bytes: &[u8]) {
        self.0 += bytes.len() + size_of::<Vec<u8>>();
    }

    fn finish(&self) -> u64 {
        self.0 as u64
    }
}

struct Row<K> {
    key: K,
    text: rc::Rc<reply::Made>,
    end: timer::Due,
    at: line::Key<key::Tag>,
}

/// texts by their keys, each until its end, the oldest goes first; all of them in so many bytes, wherever they are
pub(crate) struct Rows<K> {
    seed: hash::RandomState,
    chart: map::Chart<key::Tag, Row<K>>,
    line: line::Line<key::Tag, 0>,
    free: line::Stack<key::Tag, 0>,
    tags: line::Rows<key::Tag, 1>,
    limit: u32,
    room: reply::Store,
}

impl<K> Rows<K> {
    pub(crate) fn new(most: usize) -> Self {
        use o3::store::layout::Starved;
        Self {
            seed: hash::RandomState::new(),
            chart: Starved::settle(map::Chart::new(range::Fitted::fixed::<0>())),
            line: line::Line::BLANK,
            free: line::Stack::BLANK,
            tags: line::Rows::BLANK,
            limit: 0,
            room: reply::Store::new(most),
        }
    }

    const fn index(limit: u32) -> usize {
        let cell = size_of::<Option<(key::Tag, Row<K>)>>();
        limit as usize * (2 * cell + 2 * size_of::<key::Tag>())
    }

    fn oldest(&mut self) -> Option<map::Occupied<'_, key::Tag, Row<K>>> {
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

impl<K: Eq + hash::Hash> Rows<K> {
    pub(crate) fn key(&self, own: K) -> Key<K> {
        Key::new(&self.seed, own)
    }

    /// what a key takes beside its text
    fn size(key: &K) -> usize {
        use std::mem::needs_drop;
        let mut held = Weight(0);
        if needs_drop::<K>() {
            key.hash(&mut held);
        }
        held.0 + MORE
    }

    /// room for so much more: the oldest go, but none that is on its way, for that frees nothing
    fn make(&mut self, more: usize) {
        let mut looks = 0;
        while looks < LOOKS
            && !self.room.is_free(more)
            && let Some(at) = self.line.front()
        {
            let oldest = self.oldest();
            if oldest.is_some_and(|mut row| reply::Made::is_out(&row.get().text)) {
                self.line.renew(&mut self.tags, at);
                looks += 1;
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

    pub(crate) fn find(&self, key: &Key<K>, now: timer::Tick) -> Option<&rc::Rc<reply::Made>> {
        let row = self.chart.seek(&key.tag)?;
        (row.key == key.own && !row.end.is_past(now)).then_some(&row.text)
    }

    pub(crate) fn keep(
        &mut self,
        key: Key<K>,
        text: rc::Rc<reply::Made>,
        end: timer::Due,
        now: timer::Tick,
    ) {
        let Key { own: key, tag } = key;
        let size = Self::size(&key);
        for _ in 0..ENDED {
            let Some(mut held) = self.oldest() else { break };
            if !held.get().end.is_past(now) {
                break;
            }
            let (_, row) = held.take();
            self.lose(row);
        }
        if end.is_past(now) {
            return;
        }
        if self.line.len() == self.limit && self.grow().is_err() {
            self.drop();
        }
        self.make(size);
        if !self.room.is_free(size) {
            return;
        }
        if let Ok(room) = self.free.room(&mut self.tags)
            && let Ok(place) = self.chart.entry(tag)
        {
            let at = room.push(tag);
            let row = Row { key, text, end, at };
            match place {
                map::Entry::Vacant(offer) => {
                    offer.insert(row);
                }
                map::Entry::Occupied(mut held) => {
                    use std::mem::replace;
                    let old = replace(held.get(), row);
                    self.free.take(&mut self.line, &mut self.tags, old.at);
                    self.room.size -= Self::size(&old.key);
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

    fn lose(&mut self, row: Row<K>) {
        self.free.take(&mut self.line, &mut self.tags, row.at);
        self.room.size -= Self::size(&row.key);
    }
}
