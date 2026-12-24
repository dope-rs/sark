use crate::reply;
use o3::{data::bytes::write, proof::decimal};

/// what `content-length` says in both packs: how many figures, and these, or blanks for a size that is guessed
#[derive(Clone, Copy)]
pub enum Length {
    Known(u64),
    Guess(reply::Places),
}

impl Length {
    /// `None`: nothing is said of such a size
    #[inline(always)]
    pub fn new(size: reply::Size) -> Option<Self> {
        match size {
            reply::Size::Known(size) => Some(Self::Known(size)),
            reply::Size::Later(guess) => Some(Self::Guess(reply::Places::of(guess))),
            reply::Size::Open | reply::Size::None => None,
        }
    }

    #[inline(always)]
    pub fn text(self) -> impl write::Phrase {
        let (places, known, guess) = match self {
            Self::Known(size) => {
                let known = decimal::Printer::new(size);
                (reply::Places::of(size), Some(known), None)
            }
            Self::Guess(places) => (places, None, Some(places.blank())),
        };
        ([places.count() as u8], (known, guess))
    }

    /// the same as one word, and how many bytes of it count, from 1 to `MOST`, which is 999,999 at the most
    #[inline(always)]
    pub fn word<const MOST: usize>(size: reply::Size) -> Option<([u8; 8], usize)> {
        use o3::proof::range::Fitted;
        let few = Fitted::try_new(size.guess()).ok()?;
        let (known, count) = decimal::Printer::word::<MOST>(few);
        let figures = match size {
            reply::Size::Known(1..) => known,
            reply::Size::Later(_) => u64::from_le_bytes([b' '; 8]),
            _ => return None,
        };
        let word = u64::from(count) | figures << 8;
        Some((word.to_le_bytes(), 1 + count as usize))
    }

    /// a guess whose figures end at `end` becomes `size`; where they end now, for they may be more or fewer
    #[inline(always)]
    pub fn settle(self, sheet: &mut reply::Sheet<'_>, end: usize, size: usize) -> usize {
        let Self::Guess(places) = self else {
            return end;
        };
        let now = places.fill(sheet, end, size);
        if now != end {
            let count = places.count() + now - end;
            sheet.text()[now - count - 1] = count as u8;
        }
        now
    }
}
