use crate::json::{self, doc::row};
use o3::data::bytes::scan;

const LOW: u128 = u32::MAX as u128;
const SIGNS: u128 = !(1 << b',' | 1 << b':' | 1 << b'[' | 1 << b']' | 1 << b'{' | 1 << b'}');
const MARKS: u128 = SIGNS & !(1 << b' ');
const LIGHT: u128 = LOW | 1 << b' ';
const WIDTH: usize = 64;
const GROUP: usize = 12;
pub(super) const VIEW: usize = WIDTH + 2;
pub(super) const FEW: usize = 32;
pub(super) const SPARE: usize = 16;
pub(super) const FRONT: usize = 32;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Plain,
    Blank,
    Inner,
}

/// the signs and the backslashes in a block of the text that has backslashes
#[derive(Clone, Copy, Default)]
pub(super) struct Word {
    /// where the block begins in the low half, how many signs stand before it in the high one
    pub(super) place: u64,
    pub(super) signs: u64,
    pub(super) lead: u64,
}

pub(super) struct Tape {
    pub(super) bytes: Vec<u8>,
    pub(super) words: Vec<Word>,
    pub(super) len: usize,
    pub(super) count: usize,
    pub(super) is_coded: bool,
    blank: [u64; 2],
}

/// a text that is not written as a machine writes it
struct Odd;

/// what was seen in any of the blocks
#[derive(Default)]
struct Seen {
    fault: u64,
    lead: u64,
    blank: [u64; 2],
}

struct Walk {
    zone: json::zone::Zone,
    carry: u64,
    edge: [u64; 3],
    seen: Seen,
    count: usize,
    depth: usize,
    words: Vec<Word>,
}

fn skip(slash: u64, carry: u64) -> (u64, u64) {
    const EVEN: u64 = 0x5555_5555_5555_5555;
    if slash | carry == 0 {
        return (0, 0);
    }
    let bits = slash & !carry;
    let next = bits << 1 | carry;
    let (sum, carry) = (bits & !EVEN & !next).overflowing_add(bits);
    ((EVEN ^ sum << 1) & next, u64::from(carry))
}

impl Walk {
    fn new(size: usize) -> Self {
        Self {
            zone: json::zone::Zone::default(),
            carry: 0,
            edge: [1, 0, 1],
            seen: Seen::default(),
            count: 0,
            depth: 0,
            words: Vec::with_capacity(size.div_ceil(WIDTH) + 1),
        }
    }

    fn note(&mut self, base: usize, signs: u64, lead: u64) {
        let place = base as u64 | (self.count as u64) << 32;
        self.words.push(Word { place, signs, lead });
        self.seen.lead |= lead;
        self.count += signs.count_ones() as usize;
    }

    /// the quick way through a text without a blank between its signs
    fn plain(&mut self, text: &[u8], len: usize) -> Result<(), Odd> {
        let blocks = &text.as_chunks::<WIDTH>().0[..len.div_ceil(WIDTH)];
        self.words.resize(blocks.len(), Word::default());
        let words = &mut self.words[..blocks.len()];
        let (mut zones, mut carry, mut low) = (self.zone, 0, 0);
        let (mut before, mut after) = (1, 0);
        let (mut count, mut n, mut all) = (0, 0, 0);
        for (at, block) in blocks.iter().enumerate() {
            let slash = scan::Class::<{ !(1 << b'\\') }, false>::block(block);
            let quotes = scan::Class::<{ !(1 << b'"') }, false>::block(block);
            let marks = scan::Class::<SIGNS, false>::block(block);
            low |= scan::Class::<{ !LOW }, false>::block(block);
            let skipped;
            (skipped, carry) = skip(slash, carry);
            let quotes = quotes & !skipped;
            let zone = zones.next(quotes);
            let signs = marks & !zone;
            let (open, shut) = (quotes & zone, quotes & !zone);
            let fault = open & !(signs << 1 | before) | (shut << 1 | after) & !signs;
            if fault | slash & !zone != 0 {
                self.words.clear();
                return Err(Odd);
            }
            (before, after) = (signs >> 63, shut >> 63);
            let place = (at * WIDTH) as u64 | count << 32;
            let lead = slash & !skipped;
            words[n] = Word { place, signs, lead };
            all |= lead;
            n += usize::from(signs | lead != 0);
            count += u64::from(signs.count_ones());
        }
        if low != 0 || zones.is_open() {
            self.words.clear();
            return Err(Odd);
        }
        if let Some(word) = words[..n].last_mut() {
            let past = word.signs & !(u64::MAX >> (WIDTH - 1 - (len - 1) % WIDTH));
            word.signs ^= past;
            count -= u64::from(past.count_ones());
        }
        self.words.truncate(n);
        self.count = count as usize;
        self.seen.lead = all;
        Ok(())
    }

    fn limit(&mut self, block: &[u8; WIDTH], mut signs: u64, gaps: u64, end: u64, head: u8) -> u64 {
        match head {
            b'"' => end ^ end.wrapping_sub(1),
            b'[' | b'{' => {
                while signs != 0 {
                    let byte = block[signs.trailing_zeros() as usize];
                    match byte {
                        b'[' | b'{' => self.depth += 1,
                        b']' | b'}' => {
                            self.depth = self.depth.wrapping_sub(1);
                            if self.depth == 0 {
                                return signs ^ (signs - 1);
                            }
                        }
                        _ => {}
                    }
                    signs &= signs - 1;
                }
                u64::MAX
            }
            _ => {
                let stop = signs | gaps;
                !stop & stop.wrapping_sub(1)
            }
        }
    }

    fn blank<const INNER: bool>(&mut self, text: &[u8], head: u8) -> usize {
        let mut base = 0;
        while base < text.len() {
            let rest = &text[base..];
            let mut last;
            let block = if let Some(block) = rest.first_chunk() {
                block
            } else {
                last = [b' '; WIDTH];
                last[..rest.len()].copy_from_slice(rest);
                &last
            };
            let slash = scan::Class::<{ !(1 << b'\\') }, false>::block(block);
            let quotes = scan::Class::<{ !(1 << b'"') }, true>::block(block);
            let marks = scan::Class::<MARKS, false>::block(block);
            let light = scan::Class::<{ !LIGHT }, true>::block(block);
            let wide = light & quotes;
            let low = light & !(marks | quotes);
            let skipped;
            (skipped, self.carry) = skip(slash, self.carry);
            let quotes = quotes & !(light | skipped);
            let zone = self.zone.next(quotes);
            let signs = marks & !(zone | light);
            let end = quotes & !zone;
            let mask = if INNER {
                self.limit(block, signs, light & !wide, end, head)
            } else {
                u64::MAX
            };
            let space = light & !(zone | wide);
            let mut before = signs << 1 | self.edge[0];
            let mut next = end << 1 | self.edge[1];
            let prev = self.edge[2];
            self.edge = [signs >> 63, end >> 63, signs >> 63];
            if space != 0 {
                let (a, after) = before.overflowing_add(space);
                let (b, close) = next.overflowing_add(space);
                before = a;
                next = b & !space;
                self.edge[0] |= u64::from(after);
                self.edge[1] |= u64::from(close);
                let blank = space & mask & !u64::MAX.unbounded_shl(rest.len() as u32);
                self.seen.blank[0] |= blank;
                self.seen.blank[1] |= blank & !(signs << 1 | prev);
            }
            let mut bad = quotes & zone & !before | next & !signs | slash & !zone;
            if low != 0 {
                use crate::json::read::look::WHITE;
                bad |= low & zone | scan::Class::<{ !LOW | WHITE }, false>::block(block);
            }
            self.seen.fault |= bad & mask;
            if mask != u64::MAX {
                self.zone = json::zone::Zone::default();
            }
            self.note(base, signs & mask, slash & !skipped & mask);
            base += mask.count_ones() as usize;
            if INNER
                && (mask != u64::MAX
                    || self.depth == 0
                        && !self.zone.is_open()
                        && matches!(head, b'[' | b'{' | b'"'))
            {
                break;
            }
        }
        base.min(text.len())
    }
}

/// a `]` ends whatever is open: in front it stops a look back, behind it lets a whole block be read past the end
fn padded(text: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(FRONT + text.len() + VIEW);
    bytes.extend_from_slice(&[b']'; FRONT]);
    bytes.extend_from_slice(text);
    bytes.extend_from_slice(&[b']'; VIEW]);
    bytes
}

impl Tape {
    pub(super) fn read(text: &[u8], mode: Mode) -> Option<Self> {
        let head = *text.first()?;
        let mut len = text.len();
        let mut walk = Walk::new(if mode == Mode::Inner { WIDTH } else { len });
        let bytes = if mode == Mode::Inner {
            len = walk.blank::<true>(text, head);
            padded(&text[..len])
        } else {
            let bytes = padded(text);
            if mode == Mode::Blank || walk.plain(&bytes[FRONT..], len).is_err() {
                len = walk.blank::<false>(text, head);
            }
            bytes
        };
        let is_again = mode == Mode::Blank && walk.seen.blank == [0; 2];
        if walk.seen.fault != 0 || walk.zone.is_open() || len == 0 || is_again {
            return None;
        }
        Some(Self {
            bytes,
            len,
            count: walk.count + 1,
            is_coded: walk.seen.lead != 0,
            blank: walk.seen.blank,
            words: walk.words,
        })
    }

    pub(super) fn gather(
        &self,
        places: &mut [u32],
        pairs: &mut [[u8; 2]],
        lanes: [&mut [u8]; 2],
    ) -> Option<(Vec<row::Row>, usize)> {
        let count = self.count;
        let text = &self.bytes[FRONT..];
        gather(text, &self.words, &mut places[1..], &mut pairs[1..]);
        pairs[0] = [b':', text[0]];
        places[0] = u32::MAX;
        places[count] = self.len as u32;
        let (places, pairs) = (&places[..=count], &pairs[..count]);
        let [signs, first] = lanes.map(|lane| &mut lane[..count]);
        for ((pair, sign), first) in pairs.iter().zip(&mut *signs).zip(&mut *first) {
            let pair = u16::from_le_bytes(*pair);
            *sign = pair as u8;
            *first = (pair >> 8) as u8;
        }
        let mut rows = Vec::with_capacity(count + count / 4 + 2 * SPARE);
        let (most, size) = match self.blank {
            [0, _] => {
                let mut most = 0;
                let (starts, ends) = (&places[..count], &places[1..]);
                let spans = starts.iter().zip(ends).zip(&*signs);
                rows.extend(spans.map(|((&a, &b), &sign)| {
                    let from = a.wrapping_add(1);
                    let len = b.wrapping_sub(from);
                    most |= len;
                    row::Row::new(from, len, sign)
                }));
                (most, self.len)
            }
            [_, 0] => self.trim::<false>(places, signs, first, &mut rows),
            _ => self.trim::<true>(places, signs, first, &mut rows),
        };
        rows.extend_from_slice(&[row::Row::BLANK; SPARE]);
        (most < row::Row::MOST).then_some((rows, size))
    }

    /// the longest of them all, or more, and how many letters are left
    fn trim<const RUN: bool>(
        &self,
        places: &[u32],
        signs: &[u8],
        first: &mut [u8],
        rows: &mut Vec<row::Row>,
    ) -> (u32, usize) {
        let text = &self.bytes[FRONT..];
        let prev = &self.bytes[FRONT - 1..];
        let (mut most, mut size) = (0, signs.len() - 1);
        for ((&[left, right], &sign), first) in places.array_windows().zip(signs).zip(first) {
            let mut a = left.wrapping_add(1) as usize + usize::from(*first <= b' ');
            let mut b = right as usize;
            if RUN {
                use o3::data::bytes::scan::Stop;
                while text[a] <= b' ' {
                    let stop =
                        scan::Class::<LIGHT, true>::stops(&text[a..].as_chunks().0[0]).first();
                    let len = stop.map_or(16, Stop::get);
                    a += len;
                    if len < 16 {
                        break;
                    }
                }
                b -= usize::from((a < b) & (prev[b] <= b' '));
                if (a < b) & (prev[b] <= b' ') {
                    loop {
                        let mut chunk = self.bytes[b + FRONT - 16..].as_chunks::<16>().0[0];
                        chunk.reverse();
                        let stop = scan::Class::<LIGHT, true>::stops(&chunk).first();
                        let len = stop.map_or(16, Stop::get);
                        b -= len;
                        if len < 16 {
                            break;
                        }
                    }
                }
            }
            let len = (b - a) as u32;
            most |= len;
            size += b - a;
            rows.push(row::Row::new(a as u32, len, sign));
            *first = text[a];
        }
        (most, size)
    }
}

fn gather(text: &[u8], words: &[Word], places: &mut [u32], pairs: &mut [[u8; 2]]) {
    for word in words {
        let base = word.place as u32 as usize;
        let n = (word.place >> 32) as usize;
        let mut signs = word.signs;
        let block = &text[base..][..VIEW];
        let to = &mut places[n..][..GROUP];
        let pair = &mut pairs[n..][..GROUP];
        for k in 0..GROUP {
            let j = signs.trailing_zeros() as usize;
            to[k] = (base + j) as u32;
            pair[k] = [block[j], block[j + 1]];
            signs &= signs.wrapping_sub(1);
        }
        let mut more = n + GROUP;
        while signs != 0 {
            let j = signs.trailing_zeros() as usize;
            places[more] = (base + j) as u32;
            pairs[more] = [block[j], block[j + 1]];
            signs &= signs - 1;
            more += 1;
        }
    }
}
