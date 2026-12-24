use crate::json::doc::{row, tape};

struct Coded<'a> {
    words: &'a [tape::Word],
    base: usize,
    row: usize,
    signs: u64,
    lead: u64,
}

impl Coded<'_> {
    fn next(&mut self, from: usize) -> Option<usize> {
        self.lead &= u64::MAX.unbounded_shl((from - self.base) as u32);
        while self.lead == 0 {
            let word = self.words.split_off_first()?;
            self.base = word.place as u32 as usize;
            self.row = (word.place >> 32) as usize;
            (self.signs, self.lead) = (word.signs, word.lead);
            if from > self.base {
                self.lead &= u64::MAX.unbounded_shl((from - self.base) as u32);
            }
        }
        Some(self.base + self.lead.trailing_zeros() as usize)
    }

    fn index(&self, at: usize) -> usize {
        self.row + (self.signs & ((1 << (at - self.base)) - 1)).count_ones() as usize
    }
}

/// reads the escapes where they stand, and says how much shorter the text is without them
pub(super) fn strings(
    text: &mut [u8],
    rows: &mut [row::Row],
    words: &[tape::Word],
) -> Option<usize> {
    let mut cuts = Coded {
        words,
        base: 0,
        row: 0,
        signs: 0,
        lead: 0,
    };
    let mut gone = 0;
    let mut next = cuts.next(0);
    while let Some(mut at) = next {
        let slot = rows.get_mut(cuts.index(at))?;
        let end = slot.from() + slot.len();
        let mut write = at;
        let mut is_coded = false;
        while at != end {
            let mut after = at;
            while let [b'\\', tail @ ..] = text.get(after..end)? {
                use o3::data::bytes::json::Escape;
                let (code, size) = Escape::read(tail)?;
                after += 1 + size;
                if code.is_ascii() {
                    is_coded |= matches!(code, ..' ' | '"' | '\\');
                    text[write] = code as u8;
                    write += 1;
                } else {
                    let spelled = text[write..].first_chunk_mut::<4>()?;
                    write += code.encode_utf8(spelled).len();
                }
            }
            next = cuts.next(after);
            at = next.unwrap_or(end).min(end);
            text.copy_within(after..at, write);
            write += at - after;
        }
        text[write..end].fill(b' ');
        gone += end - write;
        *slot = slot.coded(write - slot.from(), is_coded);
    }
    Some(gone)
}
