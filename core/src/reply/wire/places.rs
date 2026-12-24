use crate::reply;
use o3::{
    data::bytes::write,
    proof::{decimal, range},
};

/// the blank places for a length that nobody knows yet, in front of the body
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Places(range::Fitted<usize, range::Degree<{ Self::MOST }>>);

impl Places {
    const MOST: usize = 15;
    pub(in crate::reply) const NONE: Self = Self(range::Fitted::ZERO);

    /// as many as this length has figures
    #[inline(always)]
    pub(in crate::reply) fn of(length: usize) -> Self {
        Self(range::Degree::mask(match length {
            0..1000 => 1 + usize::from(length > 9) + usize::from(length > 99),
            1000..100_000 => 4 + usize::from(length > 9999),
            _ => decimal::Printer::new(length).width().get(),
        }))
    }

    pub(in crate::reply) const fn count(self) -> usize {
        self.0.get()
    }

    #[inline(always)]
    pub fn blank(self) -> impl write::Phrase {
        use o3::data::bytes::write::Block;
        Block(&[b' '; Self::MOST], self.0)
    }

    /// puts a length into these places in front of `end`; where it ends, for what follows moves if it has more figures
    #[inline(always)]
    pub fn fill(self, sheet: &mut reply::Sheet<'_>, end: usize, length: usize) -> usize {
        use std::mem::take;
        const LINE: usize = 8;
        if let Ok(few) = range::Fitted::try_new(length)
            && let (word, count) = decimal::Printer::word::<999_999>(few)
            && count as usize == self.count()
            && let Some(line) = sheet.text().get_mut(end.wrapping_sub(LINE)..)
            && let Some(last) = line.first_chunk_mut::<LINE>()
        {
            let word = word << (u64::BITS - 8 * count);
            *last = (u64::from_le_bytes(*last) | word).to_le_bytes();
            return end;
        }
        let size = sheet.size();
        *sheet = Self::put(take(sheet), (end - self.count(), end), length);
        end + sheet.size() - size
    }

    /// a number takes the place of these letters, and what stands behind them moves if it has more or fewer
    #[cold]
    #[inline(never)]
    pub(in crate::reply) fn put(
        mut sheet: reply::Sheet<'_>,
        (from, end): (usize, usize),
        number: usize,
    ) -> reply::Sheet<'_> {
        let size = sheet.size();
        sheet.run(decimal::Printer::new(number));
        let count = sheet.size() - size;
        let text = &mut sheet.text()[from..];
        let (kept, last) = (end - from, size - from);
        let mut letters = [0; decimal::Printer::<usize>::LIMIT];
        letters[..count].copy_from_slice(&text[last..]);
        if count != kept {
            text.copy_within(kept..last, count);
        }
        text[..count].copy_from_slice(&letters[..count]);
        sheet.cut(size + count - kept);
        sheet
    }
}
