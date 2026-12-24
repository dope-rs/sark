use crate::{head, pack::rows};

pub(super) mod answer;

/// a block that was read to its end
#[derive(Clone, Copy, Debug)]
pub struct Section<'a> {
    pub(super) rows: &'a rows::Rows,
    pub(super) text: &'a [u8],
    pub(super) tally: &'a rows::Tally<'a>,
}

const fn all<const N: usize>(sorts: [rows::Sort; N]) -> u64 {
    let mut all = 0;
    let mut at = 0;
    while at < N {
        all |= rows::Entry::once(sorts[at]);
        at += 1;
    }
    all
}

const USUAL: u64 = all([
    rows::Sort::Verb,
    rows::Sort::Scheme,
    rows::Sort::Peer,
    rows::Sort::Path,
]);
const FRONT: u64 = USUAL | all([rows::Sort::Protocol]);

impl<'a> Section<'a> {
    pub(super) const FRONT: u64 = FRONT;

    pub const fn new(
        rows: &'a rows::Rows,
        text: &'a rows::Pad,
        tally: &'a rows::Tally<'a>,
    ) -> Self {
        Self {
            rows,
            text: text.text(),
            tally,
        }
    }

    pub const fn size(&self) -> usize {
        self.tally.size()
    }

    pub const fn trailers(&self) -> Result<(), rows::Fault> {
        const NONE: u64 = FRONT | all([rows::Sort::Status, rows::Sort::Host, rows::Sort::Length]);
        if self.tally.count.is_bad() || self.tally.count.has_flag(NONE) {
            Err(rows::Fault::Bad)
        } else if self.tally.size() > head::LIMIT {
            Err(rows::Fault::Long)
        } else {
            Ok(())
        }
    }

    /// the four rows in front, each once, nothing odd behind them, and not too much of it
    #[inline(always)]
    pub(super) const fn is_usual(count: &rows::Count) -> bool {
        const ODD: u64 = FRONT | all([rows::Sort::Host]) | rows::Entry::BAD | rows::Entry::ODD;
        let twice = (count.sum ^ count.seen) & rows::Entry::ONCE;
        count.seen & ODD == USUAL
            && twice | count.late & rows::Entry::LINE == 0
            && count.size() <= head::LIMIT
    }

    pub fn sound(&'a self) -> Result<rows::Sound<'a>, rows::Fault> {
        if self.tally.count.has_flag(rows::Entry::ODD) {
            self.odd()?;
        }
        Ok(rows::Sound(self))
    }

    /// the head of an answer: its status in front of the lines, and nothing that only a request says
    pub fn answer(&'a self) -> Result<rows::Answer<'a>, rows::Fault> {
        const STATUS: u64 = all([rows::Sort::Status]);
        let count = &self.tally.count;
        if count.is_bad() || count.seen & (FRONT | STATUS) != STATUS {
            Err(rows::Fault::Bad)
        } else if count.size() > head::LIMIT {
            Err(rows::Fault::Long)
        } else {
            use crate::pack::rows::section::answer::Answer;
            Ok(Answer(self))
        }
    }

    /// a code that is none ends its connection, also where nobody wants the letters
    #[cold]
    pub fn check(&self, pad: &mut rows::Pad) -> Result<(), rows::Fault> {
        if let head::Asked::Coded(rest) = self.tally.asked
            && let Err(fault @ rows::Fault::Broken) = rest.letters(pad)
        {
            return Err(fault);
        }
        Ok(())
    }

    pub(super) fn part(&self, sort: rows::Sort) -> Option<&'a [u8]> {
        let (field, _) = self.rows.facts[sort as usize];
        self.tally
            .count
            .has_sort(sort)
            .then(|| field.value.of(self.text))
    }

    pub(super) fn host(&self) -> &'a [u8] {
        let host = self.part(rows::Sort::Peer);
        host.or_else(|| self.part(rows::Sort::Host))
            .unwrap_or_default()
    }

    pub(super) fn verb(&self) -> crate::Verb {
        let (_, verb) = self.rows.facts[rows::Sort::Verb as usize];
        crate::Verb::ALL[(verb % 8) as usize]
    }

    fn is_star(&self) -> bool {
        matches!(self.tally.asked, head::Asked::Text) && self.part(rows::Sort::Path) == Some(b"*")
    }

    #[inline(never)]
    fn odd(&self) -> Result<(), rows::Fault> {
        let tally = self.tally;
        if tally.count.is_bad() || tally.count.has_sort(rows::Sort::Status) {
            return Err(rows::Fault::Bad);
        }
        if tally.size() > head::LIMIT {
            return Err(rows::Fault::Long);
        }
        if !tally.count.has_sort(rows::Sort::Verb) {
            return Err(rows::Fault::Bad);
        }
        if tally.count.has_flag(rows::Entry::ALIEN) {
            return Err(rows::Fault::Unknown);
        }
        if self.is_right() {
            Ok(())
        } else {
            Err(rows::Fault::Bad)
        }
    }

    fn is_right(&self) -> bool {
        let has = |sort| self.tally.count.has_sort(sort);
        let verb = self.verb();
        let tunnel = verb == crate::Verb::Connect;
        let is_plain = tunnel && !has(rows::Sort::Protocol);
        [has(rows::Sort::Scheme), has(rows::Sort::Path)] == [!is_plain; 2]
            && (has(rows::Sort::Peer) || !tunnel && has(rows::Sort::Host))
            && (tunnel || !has(rows::Sort::Protocol))
            && (verb == crate::Verb::Options || !self.is_star())
            && match (self.part(rows::Sort::Peer), self.part(rows::Sort::Host)) {
                (Some(peer), Some(host)) => peer.eq_ignore_ascii_case(host),
                _ => true,
            }
    }
}
