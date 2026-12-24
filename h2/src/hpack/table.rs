use dope_manifold::{conn, io};
use sark::pack::{self, rows};

/// so many rows are passed over before the rest moves to the front
const GONE: usize = 128;
/// so many rows lie behind the fixed ones of HPACK within one byte
const NEAR: usize = 126 - rows::Statics::TWO.len();

/// who pays for the memory of a table
struct Debt {
    /// its letters lie in less than this, or they have to be paid anew
    paid: usize,
    loan: Option<conn::Loan>,
}

/// the rows that a peer has a connection remember
pub(crate) struct Table {
    rows: Vec<rows::Entry>,
    gone: usize,
    near: usize,
    text: rows::Pad,
    ends: usize,
    size: usize,
    limit: usize,
    debt: Debt,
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
            debt: Debt {
                paid: 1,
                loan: None,
            },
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
        if self.rows.len() == self.rows.capacity() {
            self.debt.paid = 0;
        }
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
    pub(crate) fn rest(&mut self, seen: &io::Seen<'_, '_>) {
        self.text.cut(self.ends);
        if self.text.room() >= self.debt.paid {
            self.owe(seen);
        }
    }

    /// it lies in more memory than before: what is too much goes back, the rest its peer has filled
    #[cold]
    fn owe(&mut self, seen: &io::Seen<'_, '_>) {
        // its row pays for a small one
        const FREE: usize = 1 << 10;
        if self.text.room() > 4 * Self::MAX {
            self.pack();
            self.text.trim(4 * Self::MAX);
        }
        let size = self.text.room() + self.rows.capacity() * size_of::<rows::Entry>();
        self.debt.paid = self.text.room() + 1;
        self.debt.loan = None;
        if size > FREE {
            let more = (size - FREE) as u32;
            self.debt.loan = Some(seen.pass.purse.earn(seen.row, more, seen.now));
        }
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
