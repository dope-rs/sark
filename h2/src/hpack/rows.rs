use o3::data::bytes::write;

/// lines that go by their rows alone, seven at the most
#[derive(Clone, Copy)]
pub(crate) struct Rows {
    names: [u8; 8],
    count: usize,
}

impl Rows {
    pub(crate) const NONE: Self = Self {
        names: [0; 8],
        count: 0,
    };

    /// as one word, for it stays in a register
    #[inline(always)]
    pub(crate) const fn and(self, row: u8) -> Self {
        let word = u64::from_le_bytes(self.names) | (row as u64) << (8 * self.count);
        Self {
            names: word.to_le_bytes(),
            count: self.count + 1,
        }
    }

    #[inline(always)]
    pub(crate) const fn text(self) -> ([u8; 8], usize) {
        (self.names, self.count)
    }

    #[inline(always)]
    pub(crate) fn block(&self) -> write::Block<'_, 8> {
        use o3::proof::range::Degree;
        write::Block(&self.names, Degree::<7>::mask(self.count).fit())
    }
}
