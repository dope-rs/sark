/// the byte that names a row, RFC 7541 6.1; below 128 the place of a row in the answer that is being written; or none
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Name(u8);

impl Name {
    pub(crate) const NONE: Self = Self(0);
    /// the newest row, behind the fixed ones
    const NEWEST: u8 = 0x80 | 62;

    /// the row that enters as the `at`th of an answer: nobody can name it before that is out
    pub(crate) const fn new(at: u8) -> Self {
        Self(at)
    }

    #[inline(always)]
    pub(crate) const fn row(self) -> Option<u8> {
        if self.0 & 0x80 == 0 {
            None
        } else {
            Some(self.0)
        }
    }

    /// that answer is out, with so many rows
    pub(crate) const fn sent(self, rows: u8) -> Self {
        match self.0 {
            0 => self,
            1..0x80 => Self(Self::NEWEST + rows - self.0),
            name => Self(name + rows),
        }
    }

    /// it goes nowhere
    pub(crate) const fn lost(self) -> Self {
        match self.row() {
            None => Self::NONE,
            Some(_) => self,
        }
    }
}
