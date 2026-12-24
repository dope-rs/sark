use crate::pack::rows;

/// the place of the next row of a block
pub struct Spot<'r> {
    pub(super) rows: &'r mut rows::Rows,
    pub(super) at: usize,
}

impl Spot<'_> {
    #[inline(always)]
    pub fn put(self, row: &rows::Entry) -> rows::Put {
        self.rows.lines[self.at % rows::Rows::MOST] = row.field;
        self.rows.facts[row.kind()] = (row.field, row.fact);
        rows::Put(row.mark)
    }
}
