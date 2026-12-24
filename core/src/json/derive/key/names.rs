use crate::json::derive::{self, key::word};

/// the names of an object, told apart by one look at their first and last letters
pub struct Names {
    labels: &'static [word::Label],
    slots: &'static [u8; word::SLOTS],
    seed: u64,
    wanted: u64,
    is_every: bool,
}

impl Names {
    pub const fn new<const N: usize>(table: &'static derive::Table<N>) -> Self {
        let mut wanted = 0;
        let mut at = 0;
        while at < N {
            wanted |= match table.labels[at].name.as_bytes().last() {
                Some(&last) => 1 << (last & 63),
                None => u64::MAX,
            };
            at += 1;
        }
        Self {
            labels: &table.labels,
            slots: &table.slots,
            seed: table.seed,
            wanted,
            is_every: false,
        }
    }

    pub const fn every<const N: usize>(table: &'static derive::Table<N>) -> Self {
        Self {
            wanted: u64::MAX,
            is_every: true,
            ..Self::new(table)
        }
    }

    #[inline(always)]
    pub(in crate::json) const fn is_wanted(&self, last: u8) -> bool {
        self.wanted >> (last & 63) & 1 != 0
    }

    pub(in crate::json) fn name(&self, at: usize) -> Option<&'static str> {
        self.labels.get(at).map(|label| label.name)
    }

    #[inline(never)]
    pub(in crate::json) fn find(&self, text: &[u8], from: usize, end: usize) -> Option<usize> {
        use crate::json::derive::key::word::Word;
        let word = Word::new(text, from, end);
        let mut at = usize::from(self.slots[word.slot(self.seed)]);
        while let Some(label) = self.labels.get(at) {
            if label.word.is_same(word)
                && (word.len <= 16 || text.get(from..end) == Some(label.name.as_bytes()))
            {
                return Some(at);
            }
            at = usize::from(label.next);
        }
        self.is_every.then_some(self.labels.len())
    }
}
