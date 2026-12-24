/// the line in front of a chunk that goes out: its size, in as many figures as that has
pub(crate) struct Size {
    text: [u8; Self::MOST],
    len: usize,
}

impl Size {
    const END: [u8; 2] = *b"\r\n";
    const MOST: usize = u32::BITS as usize / 4 + Self::END.len();

    pub(crate) fn of(count: usize) -> Self {
        use o3::proof::decimal::Printer;
        let len = Self::room(count);
        let figures = (count as u32).to_be_bytes().map(Printer::<u8>::hex);
        let mut text = [0; Self::MOST];
        let first = Self::MOST - len;
        let (front, end) = text[..len].split_at_mut(len - Self::END.len());
        front.copy_from_slice(&figures.as_flattened()[first..]);
        end.copy_from_slice(&Self::END);
        Self { text, len }
    }

    /// how long it is for so many bytes
    pub(crate) const fn room(count: usize) -> usize {
        let bits = u32::BITS - (count as u32 | 1).leading_zeros();
        bits.div_ceil(4) as usize + Self::END.len()
    }
}

impl AsRef<[u8]> for Size {
    fn as_ref(&self) -> &[u8] {
        &self.text[..self.len]
    }
}
