use crate::reply;
use o3::{
    data::bytes::write,
    proof::{decimal, range, width},
};

/// the blank places for a length that nobody knows yet, in front of the body
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Places(range::Fitted<usize, range::Degree<{ Self::MOST }>>);

impl Places {
    const MOST: usize = 15;

    /// as many as this length has figures
    #[inline(always)]
    pub fn of(length: u64) -> Self {
        Self(range::Degree::mask(Self::letters(length)))
    }

    /// how many letters a number has: of a short one they stand in the row of a table that has the letters too
    #[inline(always)]
    pub(in crate::reply) fn letters<T: width::Bitwidth>(number: T) -> usize {
        match range::Fitted::try_new(number) {
            Ok(few) => decimal::Printer::word::<999>(few).1 as usize,
            Err(_long) => decimal::Printer::new(number).width().get(),
        }
    }

    pub const fn count(self) -> usize {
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
        if let Ok(few) = range::Fitted::try_new(length)
            && let (word, count) = decimal::Printer::word::<999_999>(few)
            && count as usize == self.count()
            && let Some(head) = sheet.text().get_mut(..end)
            && let Some(last) = head.last_chunk_mut()
        {
            let word = word << (u64::BITS - 8 * count);
            *last = (u64::from_le_bytes(*last) | word).to_le_bytes();
            return end;
        }
        let size = sheet.size();
        let from = end - self.count();
        *sheet = take(sheet).put((from, end), decimal::Printer::new(length));
        end + sheet.size() - size
    }
}
