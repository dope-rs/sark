use sark::head;

const NONE: u8 = u8::MAX;
const FOLD: u64 = u64::from_le_bytes([b' '; 8]);
const COMMON: [u64; 40] = words([
    "accept",
    "accept-encoding",
    "accept-language",
    "authorization",
    "cache-control",
    "cdn-loop",
    "cf-connecting-ip",
    "cf-ipcountry",
    "cf-ray",
    "cf-visitor",
    "content-type",
    "cookie",
    "dnt",
    "forwarded",
    "if-modified-since",
    "if-none-match",
    "origin",
    "pragma",
    "priority",
    "range",
    "referer",
    "sec-ch-ua",
    "sec-ch-ua-mobile",
    "sec-ch-ua-platform",
    "sec-fetch-dest",
    "sec-fetch-mode",
    "sec-fetch-site",
    "sec-fetch-user",
    "te",
    "traceparent",
    "upgrade-insecure-requests",
    "user-agent",
    "via",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-port",
    "x-forwarded-proto",
    "x-real-ip",
    "x-request-id",
    "x-requested-with",
]);

/// eight letters of a name, in either case
#[derive(Clone, Copy, Debug)]
struct Word {
    bits: u64,
    keep: u64,
}

/// one name with its colon
#[derive(Clone, Copy, Debug)]
#[repr(align(64))]
pub(crate) struct Entry {
    first: [Word; 2],
    last: [Word; 2],
    name: &'static str,
    pub(crate) known: Option<head::Known>,
    own: u8,
    next: u8,
}

/// the names that a page and the protocol ask for, found by five bits of a line
#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub(crate) struct Names {
    slots: [u8; 32],
    shift: u32,
    entries: [Entry; head::List::MOST],
    twins: [u8; head::List::MOST],
}

const _: () = assert!(size_of::<Entry>() == 128);

impl Word {
    const NONE: Self = Self { bits: 0, keep: 0 };

    const fn new(name: &[u8], from: usize) -> Self {
        let mut word = Self::NONE;
        let mut at = 0;
        while at < 8 && from + at <= name.len() {
            let byte = byte(name, from + at);
            let keep = !(b' ' * byte.is_ascii_alphabetic() as u8);
            word.bits |= (byte as u64) << (8 * at);
            word.keep |= (keep as u64) << (8 * at);
            at += 1;
        }
        word
    }

    const fn matches(self, word: u64) -> bool {
        (word ^ self.bits) & self.keep == 0
    }
}

impl Entry {
    const BLANK: Self = Self {
        first: [Word::NONE; 2],
        last: [Word::NONE; 2],
        name: "",
        known: None,
        own: NONE,
        next: NONE,
    };

    const fn new(name: &'static str, known: Option<head::Known>, own: u8) -> Self {
        let text = name.as_bytes();
        let last = (text.len() + 1).saturating_sub(16);
        Self {
            first: [Word::new(text, 0), Word::new(text, 8)],
            last: [Word::new(text, last), Word::new(text, last + 8)],
            name,
            known,
            own,
            next: NONE,
        }
    }

    /// where among the names of a page it stands first
    pub(crate) fn own(&self) -> Option<usize> {
        (self.own != NONE).then_some(self.own.into())
    }

    /// of the name with its colon
    pub(super) const fn size(&self) -> usize {
        self.name.len() + 1
    }

    /// does a name of more than fifteen letters go on as it begins
    fn is_long(&self, line: &[u8]) -> bool {
        let size = self.size();
        let Some(last) = line.get(..size).and_then(<[u8]>::last_chunk) else {
            return false;
        };
        let [low, high] = halves(u128::from_le_bytes(*last));
        let is_end = self.last[0].matches(low) && self.last[1].matches(high);
        is_end && (size <= 32 || self.is_same(line))
    }

    /// letter for letter, a name of more than thirty-one
    #[cold]
    fn is_same(&self, line: &[u8]) -> bool {
        line.get(..self.name.len())
            .is_some_and(|name| name.eq_ignore_ascii_case(self.name.as_bytes()))
    }
}

impl Names {
    const HTTP: u32 = head::Known::Host.bit()
        | head::Known::Length.bit()
        | head::Known::Transfer.bit()
        | head::Known::Link.bit()
        | head::Known::Expect.bit();
    const REST: u32 =
        head::Known::Upgrade.bit() | head::Known::Coding.bit() | head::Known::Media.bit();

    /// the lines without which no answer can go out
    pub(crate) const BARE: &'static Self = &Self::new(Self::HTTP, head::List::NONE);
    pub(crate) const ALL: &'static Self = &Self::new(Self::HTTP | Self::REST, head::List::NONE);

    /// the lines that a page asks for, and those of the protocol
    pub(crate) const fn of<'d, A: sark::App<'d>, P: sark::Page<'d, A>>() -> Self {
        use sark::{
            head::{Fields, Host},
            request::Media,
        };
        let shape = P::SHAPE;
        let mut wanted = Self::HTTP;
        if shape.has_flow() {
            wanted |= head::Known::Upgrade.bit();
        }
        if shape.packs || shape.terms {
            wanted |= head::Known::Coding.bit();
        }
        if shape.terms {
            wanted |= head::Known::WANTS;
        }
        if matches!(shape.body, Some(Media::Json | Media::Form)) {
            wanted |= head::Known::Media.bit();
        }
        if !<P::Asks<'d> as Fields<'d>>::COOKIES.is_empty() {
            wanted |= head::Known::Cookie.bit();
        }
        let own = <P::Asks<'d> as Fields<'d>>::NAMES;
        Self::new(wanted, own.without(Host::NAME))
    }

    const fn new(wanted: u32, own: head::List) -> Self {
        let mut names = Self {
            slots: [NONE; 32],
            shift: 0,
            entries: [Entry::BLANK; head::List::MOST],
            twins: [NONE; head::List::MOST],
        };
        let mut count = 0;
        let mut at = 0;
        while at < head::Known::ALL.len() {
            let (name, known) = head::Known::ALL[at];
            if wanted & known.bit() != 0 {
                let own = match own.place(name, 0) {
                    Some(at) => at as u8,
                    None => NONE,
                };
                names.entries[count] = Entry::new(name, Some(known), own);
                count += 1;
            }
            at += 1;
        }
        at = 0;
        while let Some(name) = own.get(at) {
            if name.is_empty() {
                at += 1;
                continue;
            }
            if let Some(twin) = own.place(name, at + 1) {
                names.twins[at] = twin as u8;
            }
            let is_first = matches!(own.place(name, 0), Some(first) if first == at);
            if is_first && !names.contains(name) {
                assert!(
                    count < head::List::MOST,
                    "one page declares at most 64 names"
                );
                names.entries[count] = Entry::new(name, None, at as u8);
                count += 1;
            }
            at += 1;
        }
        names.shift = names.best(count);
        at = 0;
        while at < count {
            let slot = slot(names.entries[at].first[0].bits, names.shift);
            names.entries[at].next = names.slots[slot];
            names.slots[slot] = at as u8;
            at += 1;
        }
        names
    }

    /// where in a line these names differ most, from each other and from the common ones
    const fn best(&self, count: usize) -> u32 {
        let mut far = 59;
        let mut at = 0;
        while at < count {
            let last = 8 * self.entries[at].name.len() as u32 + 3;
            if last < far {
                far = last;
            }
            at += 1;
        }
        let mut best = 0;
        let mut least = usize::MAX;
        let mut shift = 0;
        while shift <= far {
            let score = self.score(count, shift);
            if score < least {
                best = shift;
                least = score;
            }
            shift += 1;
        }
        best
    }

    const fn score(&self, count: usize, shift: u32) -> usize {
        let mut used = 0u32;
        let mut score = 0;
        let mut at = 0;
        while at < count {
            let bit = 1 << slot(self.entries[at].first[0].bits, shift);
            score += (used & bit != 0) as usize;
            used |= bit;
            at += 1;
        }
        at = 0;
        while at < COMMON.len() {
            score += 4 * (used >> slot(COMMON[at], shift) & 1) as usize;
            at += 1;
        }
        score
    }

    const fn contains(&self, name: &str) -> bool {
        let mut at = 0;
        while at < self.entries.len() {
            if self.entries[at].name.eq_ignore_ascii_case(name) {
                return true;
            }
            at += 1;
        }
        false
    }

    /// the one that stands in front of a line, whose first letters are these
    #[inline(always)]
    pub(super) fn find(&self, front: u128, line: &[u8]) -> Option<&Entry> {
        let [low, high] = halves(front);
        let mut at = self.slots[slot(low, self.shift)];
        while let Some(entry) = self.entries.get(usize::from(at)) {
            let is_near = entry.first[0].matches(low) && entry.first[1].matches(high);
            if is_near && (entry.size() <= 16 || entry.is_long(line)) {
                return Some(entry);
            }
            at = entry.next;
        }
        None
    }

    /// the next place of a name that a page asks for twice
    pub(crate) fn twin(&self, at: usize) -> Option<usize> {
        let twin = *self.twins.get(at)?;
        (twin != NONE).then_some(twin.into())
    }
}

/// five bits of a name, in letters of any case
const fn slot(low: u64, shift: u32) -> usize {
    ((low | FOLD) >> shift) as usize % 32
}

const fn words<const N: usize>(names: [&str; N]) -> [u64; N] {
    let mut words = [0; N];
    let mut at = 0;
    while at < N {
        words[at] = Word::new(names[at].as_bytes(), 0).bits;
        at += 1;
    }
    words
}

const fn byte(name: &[u8], at: usize) -> u8 {
    if at < name.len() { name[at] } else { b':' }
}

const fn halves(word: u128) -> [u64; 2] {
    [word as u64, (word >> 64) as u64]
}
