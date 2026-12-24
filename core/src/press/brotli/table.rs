use crate::press::brotli::{command, state};

pub(super) const HOLE: u64 = u64::MAX;

const CODED: u32 = 1 << 31;

/// which of the two trees a letter takes, by the letter in front of it
pub(super) const fn class(before: u8) -> u8 {
    matches!(before, b','..=b';' | b'X'..=b'[') as u8
}

static CLASSES: [u8; 256] = {
    let mut classes = [0; 256];
    let mut byte = 0;
    while byte < classes.len() {
        classes[byte] = class(byte as u8);
        byte += 1;
    }
    classes
};

static INNER: [bool; 256] = {
    let mut inner = [false; 256];
    let mut byte = 0;
    while byte < inner.len() {
        inner[byte] = matches!(byte as u8, b'0'..=b'9' | b'A'..=b'Z' | b'a'..=b'z' | 0x80..);
        byte += 1;
    }
    inner
};

const SITES: usize = 256;
const SPOTS: usize = 1024;
const TEXTS: usize = 1024;
/// after so many events the places are counted from one again, long before a `u32` is full
const AGE: u32 = 1 << 28;

pub(super) const EVENTS: usize = 1 << 14;
pub(super) const COMMANDS: usize = 1 << 13;
/// every letter that a text may have, and room for a step of eight behind them
pub(super) const LETTERS: usize = (state::State::MOST as usize).next_multiple_of(64) + 64;

#[derive(Clone, Copy)]
pub(super) struct Site {
    pub(super) what: u64,
    pub(super) last: u32,
}

#[derive(Clone, Copy)]
pub(super) struct Spot {
    pub(super) key: u32,
    pub(super) last: u32,
    pub(super) at: u32,
    pub(super) from: u32,
    pub(super) end: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Name {
    head: u64,
    tail: u64,
    len: u32,
}

#[derive(Clone, Copy)]
pub(super) struct Text {
    pub(super) name: Name,
    pub(super) what: u64,
    pub(super) last: u32,
    pub(super) size: u32,
    pub(super) from: u32,
    pub(super) end: u8,
}

pub(super) struct Table {
    pub(super) log: Box<[[u64; 2]; EVENTS]>,
    pub(super) commands: Box<[command::Command; COMMANDS]>,
    pub(super) texts: Box<[Text; TEXTS]>,
    pub(super) letters: Box<[u16; LETTERS]>,
    pub(super) rest: Rest,
}

pub(super) struct Rest {
    pub(super) base: u32,
    next: u64,
    sites: [Site; SITES],
    spots: [Spot; SPOTS],
    pub(super) held: Vec<u8>,
    /// where a text with escapes is spelled before it is looked up
    pub(super) said: Vec<u8>,
}

impl Site {
    const BLANK: Self = Self { what: 0, last: 0 };
}

impl Spot {
    const BLANK: Self = Self {
        key: 0,
        last: 0,
        at: 0,
        from: 0,
        end: 0,
    };
}

impl Text {
    const BLANK: Self = Self {
        name: Name {
            head: 0,
            tail: 0,
            len: u32::MAX,
        },
        what: 0,
        last: 0,
        size: 0,
        from: 0,
        end: 0,
    };
}

impl Name {
    #[inline(always)]
    pub(super) fn new(text: &[u8], is_coded: bool) -> Self {
        let len = text.len() as u32 | if is_coded { CODED } else { 0 };
        let (head, tail) = if let Some(head) = text.first_chunk()
            && let Some(tail) = text.last_chunk()
        {
            (u64::from_le_bytes(*head), u64::from_le_bytes(*tail))
        } else if let Some(head) = text.first_chunk()
            && let Some(tail) = text.last_chunk()
        {
            let (head, tail) = (u32::from_le_bytes(*head), u32::from_le_bytes(*tail));
            (u64::from(head) | u64::from(tail) << 32, 0)
        } else {
            let head = text
                .iter()
                .fold(0, |head, byte| head << 8 | u64::from(*byte));
            (head, 0)
        };
        Self { head, tail, len }
    }

    #[inline(always)]
    pub(super) const fn slot(self) -> usize {
        let word = self.head ^ self.tail.rotate_left(29) ^ (self.len as u64) << 17;
        (word.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 54) as usize
    }

    #[inline(always)]
    pub(super) const fn is_long(self) -> bool {
        self.len & !CODED > 16
    }
}

/// an array on the heap that never lies on the stack
pub(super) fn boxed<T: Copy, const N: usize>(blank: T) -> Box<[T; N]> {
    match vec![blank; N].try_into() {
        Ok(whole) => whole,
        Err(_) => Box::new([blank; N]),
    }
}

impl Table {
    #[inline(always)]
    pub(super) const fn is_inner(byte: u8) -> bool {
        INNER[byte as usize]
    }

    #[inline(always)]
    pub(super) const fn letter(before: u8, byte: u8) -> u16 {
        u16::from_le_bytes([byte, CLASSES[before as usize]])
    }

    pub(super) fn new() -> Self {
        Self {
            log: boxed([0; 2]),
            commands: boxed(command::Command::BLANK),
            texts: boxed(Text::BLANK),
            letters: boxed(0),
            rest: Rest {
                base: 1,
                next: 1,
                sites: [Site::BLANK; SITES],
                spots: [Spot::BLANK; SPOTS],
                held: Vec::new(),
                said: Vec::new(),
            },
        }
    }

    pub(super) fn clear(&mut self, events: u32) {
        let rest = &mut self.rest;
        rest.base += events;
        if rest.base > AGE {
            rest.spots = [Spot::BLANK; SPOTS];
            rest.sites = [Site::BLANK; SITES];
            rest.base = 1;
            rest.next = 1;
            self.texts.fill(Text::BLANK);
        }
        rest.held.clear();
        self.log[EVENTS - 1] = [0; 2];
    }
}

impl Rest {
    #[inline(always)]
    pub(super) fn spot(&mut self, spot: Spot, event: u32) -> Option<Spot> {
        use std::mem::replace;
        let slot = (spot.key.wrapping_mul(0x9e37_79b1) >> 22) as usize;
        let found = replace(&mut self.spots[slot % SPOTS], spot);
        let is_here = found.last.wrapping_sub(self.base) <= event;
        (is_here && found.key == spot.key).then_some(found)
    }

    #[inline(always)]
    pub(super) fn run(&self, [one, two]: [Spot; 2]) -> usize {
        let [one, two] = [one, two].map(|spot| {
            let text = self.held.get(spot.from as usize..spot.end as usize);
            text.unwrap_or_default()
        });
        let same = one.iter().zip(two).take_while(|(one, two)| one == two);
        same.count()
    }

    #[inline(never)]
    pub(super) fn is_held(&self, from: u32, text: &[u8]) -> bool {
        let held = self.held.get(from as usize..);
        held.is_some_and(|held| held.starts_with(text))
    }

    pub(super) const fn name(&mut self) -> u64 {
        self.next += 1;
        self.next << 3 | 2
    }

    pub(super) fn site(&mut self, what: u64) -> &mut Site {
        let home = (what >> 3 ^ what >> 11) as usize;
        let slot = (home..home + 32)
            .map(|at| at % SITES)
            .find(|at| self.sites[*at].what == what || self.sites[*at].what == 0);
        let slot = slot.unwrap_or_else(|| {
            self.sites = [Site::BLANK; SITES];
            home % SITES
        });
        let site = &mut self.sites[slot];
        site.what = what;
        site
    }
}
