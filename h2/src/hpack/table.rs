use sark::pack::{self, rows};

/// so many rows are passed over before the rest moves to the front
const GONE: usize = 128;
/// so many rows lie behind the fixed ones of HPACK within one byte
const NEAR: usize = 126 - rows::Statics::TWO.len();

/// the rows that a peer has a connection remember
pub(crate) struct Table {
    rows: Vec<rows::Entry>,
    gone: usize,
    near: usize,
    text: rows::Pad,
    ends: usize,
    size: usize,
    limit: usize,
}

impl Table {
    const MAX: usize = rows::Entry::TABLE;

    pub(crate) fn new() -> Self {
        Self {
            rows: Vec::new(),
            gone: 0,
            near: 0,
            text: rows::Pad::default(),
            ends: 0,
            size: 0,
            limit: Self::MAX,
        }
    }

    /// the newest rows, those that one byte of HPACK names
    #[inline(always)]
    pub(crate) fn near(&self) -> &[rows::Entry] {
        self.rows.get(self.near..).unwrap_or_default()
    }

    /// the rows, and the pad for what comes beside them
    pub(crate) fn lend(&mut self) -> (&[rows::Entry], &mut rows::Pad) {
        let rows = self.rows.get(self.gone..).unwrap_or_default();
        (rows, &mut self.text)
    }

    pub(crate) const fn text(&self) -> &rows::Pad {
        &self.text
    }

    /// what does not fit leaves an empty table
    pub(crate) fn insert(&mut self, row: rows::Entry) -> Result<(), pack::Full> {
        self.evict(self.limit.saturating_sub(row.size()));
        if row.size() > self.limit {
            self.ends = 0;
            return Err(pack::Full);
        }
        self.size += row.size();
        self.rows.push(row);
        self.reach();
        self.ends = self.text.end();
        Ok(())
    }

    pub(crate) fn narrow(&mut self, limit: usize) -> Result<(), pack::Full> {
        if limit > Self::MAX {
            return Err(pack::Full);
        }
        self.limit = limit;
        self.evict(limit);
        if self.size == 0 {
            self.ends = 0;
        }
        Ok(())
    }

    /// the letters of the last section are over
    #[inline(always)]
    pub(crate) fn rest(&mut self) {
        self.text.cut(self.ends);
        if self.text.room() > 4 * Self::MAX {
            self.clean();
        }
    }

    #[cold]
    fn clean(&mut self) {
        self.pack();
        self.text.trim(4 * Self::MAX);
    }

    /// letters of rows that are gone give their room back, once they are many
    pub(crate) fn pack(&mut self) {
        use std::mem::take;
        if self.ends <= rows::Entry::DEAD {
            return;
        }
        let old = take(&mut self.text);
        self.drain();
        for row in &mut self.rows {
            self.text.copy(&old, row);
        }
        self.ends = self.text.end();
    }

    fn evict(&mut self, room: usize) {
        while self.size > room
            && let Some(row) = self.rows.get(self.gone)
        {
            self.size -= row.size();
            self.gone += 1;
        }
        if self.gone >= GONE {
            self.drain();
        }
        self.reach();
    }

    fn drain(&mut self) {
        self.rows.drain(..self.gone);
        self.gone = 0;
        self.reach();
    }

    const fn reach(&mut self) {
        let from = self.rows.len().saturating_sub(NEAR);
        self.near = if from > self.gone { from } else { self.gone };
    }
}
