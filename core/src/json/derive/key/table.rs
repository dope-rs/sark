use crate::json::derive::key::{self, word};

/// where each name lies, worked out when it is compiled
pub struct Table<const N: usize> {
    pub(super) labels: [key::word::Label; N],
    pub(super) slots: [u8; word::SLOTS],
    pub(super) seed: u64,
}

impl<const N: usize> Table<N> {
    pub const fn new(names: [&'static str; N]) -> Self {
        assert!(
            N < key::word::NONE as usize,
            "more members than one object can name"
        );
        const TRIES: usize = 64;
        let mut seed = 0x9e37_79b9_7f4a_7c15;
        let (mut best, mut same) = Self::with(&names, seed);
        let mut tries = 1;
        while same != 0 && tries < TRIES {
            seed = seed.wrapping_mul(0xd134_2543_de82_ef95) | 1;
            let (table, other) = Self::with(&names, seed);
            if other < same {
                (best, same) = (table, other);
            }
            tries += 1;
        }
        best
    }

    const fn with(names: &[&'static str; N], seed: u64) -> (Self, usize) {
        use crate::json::derive::key::word::Word;
        let label = key::word::Label {
            word: Word::new(&[], 0, 0),
            name: "",
            next: key::word::NONE,
        };
        let mut table = Self {
            labels: [label; N],
            slots: [key::word::NONE; word::SLOTS],
            seed,
        };
        let mut same = 0;
        let mut at = 0;
        while at < N {
            let name = names[at];
            let word = Word::new(name.as_bytes(), 0, name.len());
            let slot = &mut table.slots[word.slot(seed)];
            let next = *slot;
            same += (next != key::word::NONE) as usize;
            table.labels[at] = key::word::Label { word, name, next };
            *slot = at as u8;
            at += 1;
        }
        (table, same)
    }
}
