use crate::pack::rows;

/// a block that was judged as the head of an answer
#[derive(Clone, Copy)]
pub struct Answer<'a>(pub(super) &'a rows::Section<'a>);

impl<'a> Answer<'a> {
    /// three figures, also those of an answer that another one follows
    pub fn status(self) -> u16 {
        let (_, code) = self.0.rows.facts[rows::Sort::Status as usize];
        code as u16
    }

    pub fn length(self) -> Option<u64> {
        let (_, length) = self.0.rows.facts[rows::Sort::Length as usize];
        let is_told = self.0.tally.count.has_sort(rows::Sort::Length);
        is_told.then_some(length)
    }

    /// name and value of each line, in their order
    pub fn lines(self) -> impl Iterator<Item = (&'a [u8], &'a [u8])> {
        let text = self.0.text;
        let lines = self.0.rows.behind(self.0.tally).iter();
        lines.map(move |line| (line.name.of(text), line.value.of(text)))
    }
}
