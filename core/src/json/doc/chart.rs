use crate::json::doc::{self, tape, view};
use std::ops;

const BRACES: u128 = !(1 << b'[' | 1 << b']' | 1 << b'{' | 1 << b'}');
const WORDS: u128 = !(1 << b'n' | 1 << b'f' | 1 << b't');
const NUMBERS: u128 = !(0x3ff << b'0' | 1 << b'-');
const LANE: usize = 16;
const LIST: u8 = 1;
const MAP: u8 = 2;
const NAMED: u8 = 4;
const BARE: u8 = 8;
const OPEN: u32 = 4;

/// a list or an object by its rows: from its bracket to the closing one, and where its items stand
#[derive(Clone, Copy, Default)]
pub(super) struct List {
    pub(super) open: u32,
    pub(super) close: u32,
    pub(super) first: u32,
    pub(super) count: u32,
}

/// a document as rows; the items of a list that holds other lists stand behind them, a flat list needs none
pub(super) struct Chart {
    pub(super) rows: Vec<doc::row::Row>,
    /// so many of the rows are the text itself
    pub(super) count: usize,
    pub(super) lists: Vec<List>,
    pub(super) flat: usize,
    /// so many letters at least, without blanks and with its escapes read; none behind a list that was cut
    pub(super) size: usize,
}

impl List {
    pub(super) const fn items(&self) -> ops::Range<usize> {
        self.first as usize..(self.first + self.count) as usize
    }
}

struct Lanes<'a> {
    signs: &'a [u8],
    first: &'a [u8],
}

impl Lanes<'_> {
    fn is_valid(&self, count: usize, tags: &mut [u8]) -> bool {
        let mut bad = [0u8; LANE];
        for at in (0..count).step_by(LANE) {
            let here = &self.signs[at..][..LANE + 2];
            let head = &self.first[at..][..LANE];
            let tags = &mut tags[at..][..LANE];
            let mut prev = if at == 0 { b']' } else { self.signs[at - 1] };
            for j in 0..LANE {
                let (s, f, t, u) = (here[j], head[j], here[j + 1], here[j + 2]);
                let comma = s == b',';
                let map = s == b'{';
                let close = s | 32 == b'}';
                let quote = f == b'"';
                let open = f | 32 == b'{';
                let shut = f | 32 == b'}';
                let sep = (f == b',') | (f == b':');
                let empty = open | shut | sep;
                let digit = (f.wrapping_sub(b'0') < 10) | (f == b'-');
                let scalar = digit | (f == b't') | (f == b'f') | (f == b'n');
                let key = t == b':';
                let named = prev == b':';
                let fault = !(quote | empty | scalar)
                    | sep & !close
                    | shut & (comma | (s == b':'))
                    | map & !(quote | shut)
                    | close & !(shut | (f == b','))
                    | key & !(quote & (map | comma))
                    | map & quote & !key
                    | !empty & (t | 32 == b'{')
                    | comma & (prev | 32 != b'}') & (named ^ key);
                bad[j] |= u8::from(fault);
                let flag = |is_on: bool, mark: u8| 0u8.wrapping_sub(u8::from(is_on)) & mark;
                let follows = t == b',';
                tags[j] = flag(s == b'}', LIST)
                    | flag(s == b']', MAP)
                    | flag(close & follows & (u != b':'), NAMED)
                    | flag(close & follows & (u == b':'), BARE)
                    | flag(s == b'[', LIST << OPEN)
                    | flag(map, MAP << OPEN)
                    | flag(named, NAMED << OPEN)
                    | flag(!named, BARE << OPEN);
                prev = s;
            }
        }
        u128::from_le_bytes(bad) == 0
    }
}

fn picks<const CAP: usize, const SET: u128, const N: usize>(
    from: &[u8],
    count: usize,
    list: &mut [u32],
) -> usize {
    let mut n = 0;
    for (at, block) in from.as_chunks::<64>().0.iter().enumerate() {
        use o3::data::bytes::scan::Class;
        let base = at * 64;
        if base >= count {
            break;
        }
        let mut bits = Class::<SET, false>::block(block);
        if SET == BRACES && count - base < 64 {
            bits &= !(u64::MAX << (count - base));
        }
        let size = bits.count_ones() as usize;
        let mut next = n;
        use crate::json::doc::tape::FEW;
        if CAP != FEW {
            for slot in &mut list[n..][..N] {
                *slot = (base as u32).wrapping_add(bits.trailing_zeros());
                bits &= bits.wrapping_sub(1);
            }
            next += N;
        }
        while bits != 0 {
            list[next] = base as u32 + bits.trailing_zeros();
            bits &= bits - 1;
            next += 1;
        }
        n += size;
    }
    n
}

fn brackets<const CAP: usize>(
    picks: &[u32],
    tags: &[u8],
    shut: &mut [u32],
    opens: &mut [u32],
    room: usize,
) -> Option<usize> {
    const { assert!(CAP.is_power_of_two() && CAP <= 256) }
    let mut stack = [0u64; CAP];
    let base = usize::from(u8::MAX) - room.min(CAP / 2);
    let (mut top, mut most, mut bad) = (base, 0, 0);
    let mut n = 0;
    for (at, &row) in picks.iter().enumerate() {
        let tag = u32::from(*tags.get(row as usize)?);
        let own = stack[top.wrapping_sub(1) % CAP];
        stack[top % CAP] = u64::from(row) | u64::from(tag >> OPEN) << 32;
        bad |= (own >> 32) as u32 & tag;
        *shut.get_mut(own as u32 as usize)? = row;
        *opens.get_mut(n)? = at as u32;
        n += (tag >> OPEN & 1) as usize;
        let close = (tag | tag >> 1) as usize & 1;
        top = top.wrapping_add(1).wrapping_sub(2 * close);
        most |= top;
    }
    (bad == 0 && top == base && most <= usize::from(u8::MAX)).then_some(n)
}

impl Chart {
    /// rows that stand as they are written, with no list charted
    pub(super) fn loose(rows: Vec<doc::row::Row>) -> Self {
        let size = rows.iter().map(|row| row.len() + 1).sum::<usize>();
        Self {
            count: rows.len(),
            rows,
            lists: Vec::new(),
            flat: 0,
            size: size.saturating_sub(1),
        }
    }

    pub(super) fn view<'a>(&'a self, text: &'a str) -> view::View<'a> {
        view::View {
            text,
            rows: &self.rows,
            lists: &self.lists[self.flat..],
        }
    }

    /// the rows of the items of the list with this bracket
    pub(super) fn items(&self, open: usize) -> Option<ops::Range<usize>> {
        let (flat, deep) = self.lists.split_at(self.flat);
        [flat, deep].into_iter().find_map(|lists| {
            let list = lists.binary_search_by_key(&open, |list| list.open as usize);
            Some(lists[list.ok()?].items())
        })
    }

    /// is each list where it says; not behind a change, nor behind a list that was cut off
    pub(super) fn is_charted(&self) -> bool {
        self.rows.len() != self.count && !self.is_cut()
    }

    /// has one of its lists been cut off since it was charted
    pub(super) const fn is_cut(&self) -> bool {
        self.size == 0
    }

    /// its rows as they are written, so that they can be changed
    pub(super) fn loosen(&mut self) {
        if self.rows.len() == self.count {
            return;
        }
        let mut rows = vec![self.rows[0]];
        if self.count != 1 {
            self.view("").order(1, &mut rows);
        }
        *self = Self::loose(rows);
    }

    /// takes the item or the member away that begins at `from`, and its value at `at`
    pub(super) fn cut(&mut self, from: usize, at: usize) {
        let end = self.view("").end(at);
        let sign = self.rows[from].sign();
        let next = self.rows[end].sign();
        if sign == b',' {
            self.rows.drain(from..end);
        } else if next == b',' {
            self.rows[end] = self.rows[end].signed(sign);
            self.rows.drain(from..end);
        } else {
            self.rows[from] = doc::row::Row::BLANK.signed(sign);
            self.rows.drain(from + 1..end);
        }
        self.count = self.rows.len();
    }

    /// of the members with this name in the object with this bracket only the last one stays
    pub(super) fn single(&mut self, text: &str, open: usize, name: &str) {
        use crate::json::doc::view::Walk;
        let view = self.view(text);
        let mut gone = Walk::new(view, open)
            .filter(|at| view.string(*at) == name)
            .map(|at| at..view.end(at + 1))
            .collect::<Vec<_>>();
        gone.pop();
        let mut rows = Vec::with_capacity(self.rows.len());
        let mut from = 0;
        for span in gone {
            rows.extend_from_slice(&self.rows[from..span.start]);
            from = span.end;
        }
        rows.extend_from_slice(&self.rows[from..]);
        rows[open] = rows[open].signed(b'{');
        self.count = rows.len();
        self.rows = rows;
    }

    /// so many brackets may still stand open around it
    pub(super) fn room(&self) -> usize {
        use o3::data::bytes::json::DEPTH;
        let (mut depth, mut most) = (0_usize, 0);
        for row in &self.rows[..self.count] {
            match row.sign() {
                b'[' | b'{' => depth += 1,
                b']' | b'}' => depth -= 1,
                _ => {}
            }
            most = most.max(depth);
        }
        DEPTH.saturating_sub(most)
    }

    /// charts the lists of such rows
    pub(super) fn charted(self) -> Option<Self> {
        let mut shut = vec![0; self.rows.len()];
        let (mut picks, mut opens, mut open) = (Vec::new(), Vec::new(), Vec::new());
        for (at, row) in (0..).zip(&self.rows) {
            match row.sign() {
                sign @ (b'[' | b'{') => {
                    if sign == b'[' {
                        opens.push(picks.len() as u32);
                    }
                    open.push(at);
                }
                b']' | b'}' => *shut.get_mut(open.pop()? as usize)? = at,
                _ => continue,
            }
            picks.push(at);
        }
        let mut chart = self.sort(&picks, &opens, &shut)?;
        chart.rows.extend([doc::row::Row::BLANK; doc::tape::SPARE]);
        chart.inner(&shut)
    }

    fn sort(mut self, picks: &[u32], opens: &[u32], shut: &[u32]) -> Option<Self> {
        self.lists.resize(opens.len(), List::default());
        for (n, &at) in opens.iter().enumerate() {
            let &[open, next] = picks.get(at as usize..)?.first_chunk()?;
            let close = *shut.get(open as usize)?;
            let is_flat = next == close;
            let is_none = close - open == 1 && self.rows.get(open as usize)?.len() == 0;
            let count = if is_none { 0 } else { close - open };
            let deep = opens.len() - 1 - (n - self.flat);
            let slot = if is_flat { self.flat } else { deep };
            *self.lists.get_mut(slot)? = List {
                open,
                close,
                first: open,
                count,
            };
            self.flat += usize::from(is_flat);
        }
        self.lists[self.flat..].reverse();
        Some(self)
    }

    fn inner(mut self, shut: &[u32]) -> Option<Self> {
        let (_, deep) = self.lists.split_at_mut_checked(self.flat)?;
        let mut inner = 0;
        for at in 0..deep.len() {
            let list = &deep[at];
            let mut row = list.open;
            let first = self.rows.len();
            let mut sign = b'[';
            while row < list.close {
                while deep.get(inner).is_some_and(|list| list.open <= row) {
                    inner += 1;
                }
                let content = self.rows.get_mut(row as usize)?;
                let mut end = row;
                if content.len() == 0 {
                    *content = doc::row::Row::new(inner as u32, 0, content.sign());
                    end = *shut.get(row as usize + 1)?;
                }
                let size = end - row + 1;
                if size >= doc::row::Row::MOST {
                    return None;
                }
                self.rows.push(doc::row::Row::new(row, size, sign));
                sign = b',';
                row = end + 1;
            }
            inner = at + 1;
            deep[at].first = u32::try_from(first).ok()?;
            deep[at].count = (self.rows.len() - first) as u32;
        }
        Some(self)
    }

    pub(super) fn read<const CAP: usize>(
        tape: &mut tape::Tape,
        room: usize,
        work: &mut [u32],
        lanes: &mut [u8],
    ) -> Option<Self> {
        let count = tape.count;
        let pitch = count.next_multiple_of(64) + 2;
        let (list, rest) = work.split_at_mut_checked(count + 24)?;
        let (shut, opens) = rest.split_at_mut_checked(count + 1)?;
        let (pairs, rest) = lanes.split_at_mut_checked(2 * (count + 14))?;
        let (signs, rest) = rest.split_at_mut_checked(pitch)?;
        let (first, tags) = rest.split_at_mut_checked(pitch)?;
        let (rows, size) = tape.gather(list, pairs.as_chunks_mut().0, [signs, first])?;
        if !(Lanes { signs, first }).is_valid(count, tags) {
            return None;
        }
        let mut chart = Self {
            rows,
            count,
            lists: Vec::new(),
            flat: 0,
            size,
        };
        if count > 1 {
            let size = picks::<CAP, BRACES, 20>(signs, count, list);
            let picks = &list[..size];
            let n = brackets::<CAP>(picks, tags, shut, opens, room)?;
            if first[0] | 32 != b'{' || shut[1] as usize != count - 1 {
                return None;
            }
            chart = chart.sort(picks, &opens[..n], shut)?.inner(shut)?;
        }
        use crate::json::doc::{digits::is_valid, tape::FRONT};
        let text = &tape.bytes[FRONT..];
        let size = picks::<CAP, WORDS, 4>(first, count, list);
        for &row in &list[..size] {
            use o3::data::bytes::json::End;
            let content = chart.rows[row as usize];
            let from = content.from();
            if End::word(text, from).ok()?.get() != from + content.len() {
                return None;
            }
        }
        let size = picks::<CAP, NUMBERS, 14>(first, count, list);
        is_valid(text, &chart.rows[..count + doc::tape::SPARE], &list[..size]).then_some(chart)
    }
}
