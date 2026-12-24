use crate::{head, pack::rows};

/// a block that is being read
pub struct Open<'r, 'b> {
    rows: &'r mut rows::Rows,
    count: rows::Count,
    place: &'r mut rows::Tally<'b>,
}

impl<'r, 'b> Open<'r, 'b> {
    #[inline(always)]
    pub(super) const fn new(
        rows: &'r mut rows::Rows,
        count: rows::Count,
        place: &'r mut rows::Tally<'b>,
    ) -> Self {
        Self { rows, count, place }
    }

    /// where the next row goes
    #[inline(always)]
    pub fn spot(&mut self) -> rows::Spot<'_> {
        rows::Spot {
            rows: self.rows,
            at: self.count.rows,
        }
    }

    #[inline(always)]
    pub fn count(&mut self, put: rows::Put) {
        self.count.add(put.0);
    }

    /// ends the block; a head that is not the usual one is judged by its letters
    #[inline(always)]
    pub fn close(self, text: &mut rows::Pad) -> Result<(), rows::Fault> {
        use crate::pack::rows::Section;
        let Self { rows, count, place } = self;
        place.count = count;
        if Section::is_usual(&count) {
            Ok(())
        } else {
            rows.odd(place, text)
        }
    }

    #[inline(always)]
    pub fn add(&mut self, row: &rows::Entry) {
        let put = self.spot().put(row);
        self.count(put);
    }

    /// a path at the first look, `code` stands before `rest`
    #[inline(always)]
    pub fn near(
        &mut self,
        code: &'b [u8],
        rest: &[u8],
        paths: &'static head::Paths,
    ) -> Result<(), head::Look> {
        if self.count.has_sort(rows::Sort::Path) {
            return Err(head::Look::Far);
        }
        let look = paths.near(code, rest, &mut self.place.asked);
        let head::Look::Read(mark) = look else {
            return Err(look);
        };
        self.rows.facts[rows::Sort::Path as usize] = Default::default();
        self.count.add(mark);
        Ok(())
    }

    /// a path that needs a second one
    #[inline(always)]
    pub fn path(
        &mut self,
        (look, code): (head::Look, &'b [u8]),
        paths: &'static head::Paths,
        text: &mut rows::Pad,
    ) -> Result<(), rows::Fault> {
        if self.count.has_sort(rows::Sort::Path) {
            // the first path is judged before its code is forgotten
            self.count = self.rows.settle(self.count, &mut self.place.asked, text)?;
        }
        let spot = rows::Spot {
            rows: self.rows,
            at: self.count.rows,
        };
        let put = paths.read((look, code), &mut self.place.asked, text, spot)?;
        self.count(put);
        Ok(())
    }

    /// reads the letters of a path that was taken by its code
    #[inline(always)]
    pub fn settle(self, text: &mut rows::Pad) -> Result<Self, rows::Fault> {
        let Self { rows, count, place } = self;
        let count = rows.settle(count, &mut place.asked, text)?;
        Ok(Self { rows, count, place })
    }

    pub const fn is_empty(&self) -> bool {
        self.count.seen == 0
    }

    pub const fn size(&self) -> usize {
        self.count.size()
    }
}
