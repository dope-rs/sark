/// how a line goes out: by its row, in letters that the table takes in, in letters alone
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Way {
    Row(u8),
    Keep,
    Plain,
}

impl Way {
    /// all of a line that has a row, else its name by the place in the fixed table
    #[inline(always)]
    pub(crate) const fn front(self, name: u8) -> ([u8; 1], Option<[u8; 1]>) {
        match self {
            Self::Row(row) => ([row], None),
            Self::Keep => ([0x40 | name], None),
            Self::Plain => ([15], Some([name - 15])),
        }
    }

    #[inline(always)]
    pub(crate) const fn is_row(self) -> bool {
        matches!(self, Self::Row(_))
    }
}
