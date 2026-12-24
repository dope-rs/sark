//! the lines of a head as HPACK and QPACK bring them: rows that lie in place, judged as they come

use crate::head;

mod entry;
mod fact;
mod fault;
mod label;
mod open;
mod pad;
mod part;
mod place;
mod put;
mod section;
mod slate;
mod sort;
mod sound;
mod spot;
mod statics;
mod tally;

pub use entry::Entry;
pub(crate) use fact::Fact;
pub use fault::Fault;
pub use label::Label;
pub use open::Open;
pub use pad::Pad;
pub use part::Part;
pub(crate) use place::{Field, Place};
pub use put::Put;
pub use section::{Section, answer::Answer};
pub use slate::Slate;
pub(crate) use sort::Sort;
pub use sound::Sound;
pub use spot::Spot;
pub use statics::Statics;
pub(super) use tally::Count;
pub use tally::Tally;

/// all rows of a block: each that has a meaning at its place, and all of them in their order
#[derive(Debug)]
pub struct Rows {
    pub(super) facts: [(Field, u64); 16],
    pub(super) lines: [Field; Self::MOST],
}

const _: () = assert!(
    Rows::MOST * Entry::LEAST == head::LIMIT,
    "a list that is full is a head that is too long"
);

impl Default for Rows {
    fn default() -> Self {
        Self {
            facts: Default::default(),
            lines: [Field::default(); Self::MOST],
        }
    }
}

impl Rows {
    pub(super) const MOST: usize = head::LIMIT / Entry::LEAST;

    pub(super) fn lines(&self, tally: &Tally<'_>) -> &[Field] {
        let Count { seen, rows, .. } = tally.count;
        let front = (seen & Section::FRONT).count_ones() as usize;
        self.lines.get(front..rows).unwrap_or_default()
    }

    /// those behind the status of an answer
    pub(super) fn behind(&self, tally: &Tally<'_>) -> &[Field] {
        self.lines.get(1..tally.count.rows).unwrap_or_default()
    }

    /// puts a path that was taken by its code into its place, with what its letters weigh
    #[cold]
    #[inline(never)]
    fn settle(
        &mut self,
        mut count: Count,
        asked: &mut head::Asked<'_>,
        text: &mut Pad,
    ) -> Result<Count, Fault> {
        let head::Asked::Coded(rest) = *asked else {
            return Ok(count);
        };
        count.sum = count.sum.wrapping_sub(rest.mark());
        *asked = rest.path.into();
        let row = text.path(asked, rest.code)?;
        self.facts[Sort::Path as usize] = (row.field, row.fact);
        count.sum = count.sum.wrapping_add(row.mark);
        count.seen |= row.mark;
        Ok(count)
    }

    /// ends a block whose head is not the usual one: it is judged by its letters
    #[cold]
    #[inline(never)]
    pub(super) fn odd(&mut self, tally: &mut Tally<'_>, text: &mut Pad) -> Result<(), Fault> {
        tally.count = self.settle(tally.count, &mut tally.asked, text)?;
        tally.count.seen |= Entry::ODD;
        Ok(())
    }

    #[inline(always)]
    pub fn open<'r, 'b>(&'r mut self, place: &'r mut Tally<'b>) -> Open<'r, 'b> {
        place.asked = head::Asked::Text;
        Open::new(self, Default::default(), place)
    }
}
