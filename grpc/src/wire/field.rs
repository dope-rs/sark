use crate::wire::varint;
use o3::{data::bytes::write, proof::range};

/// one field as it is written: its tag, then its number, or the size of the letters behind it
#[derive(Clone, Copy)]
pub struct Field<'a> {
    text: [u8; 16],
    size: range::Fitted<usize, range::Degree<16>>,
    part: &'a [u8],
}

impl<'a> Field<'a> {
    /// a field that has the value it would have without being written
    pub const NONE: Self = Self {
        text: [0; 16],
        size: range::Fitted::ZERO,
        part: &[],
    };

    #[inline(always)]
    fn new<const NUMBER: u32, const WIRE: u32>(
        (text, size): (u128, usize),
        part: &'a [u8],
    ) -> Self {
        let (tag, start) = const { varint::tag(NUMBER, WIRE) };
        Self {
            text: (tag | text << (8 * start)).to_le_bytes(),
            size: range::Degree::<15>::mask(start + size).fit(),
            part,
        }
    }

    #[inline(always)]
    pub fn number<const NUMBER: u32>(value: u64) -> Self {
        Self::new::<NUMBER, 0>(varint::write(value), &[])
    }

    #[inline(always)]
    pub fn four<const NUMBER: u32>(value: [u8; 4]) -> Self {
        Self::new::<NUMBER, 5>((u32::from_le_bytes(value).into(), 4), &[])
    }

    #[inline(always)]
    pub fn eight<const NUMBER: u32>(value: [u8; 8]) -> Self {
        Self::new::<NUMBER, 1>((u64::from_le_bytes(value).into(), 8), &[])
    }

    #[inline(always)]
    pub fn text<const NUMBER: u32>(text: &'a str) -> Self {
        Self::part::<NUMBER>(text.as_bytes())
    }

    #[inline(always)]
    pub fn part<const NUMBER: u32>(part: &'a [u8]) -> Self {
        Self::new::<NUMBER, 2>(varint::write(part.len() as u64), part)
    }

    #[inline(always)]
    pub(super) const fn size(&self) -> usize {
        self.size.get() + self.part.len()
    }

    #[inline(always)]
    pub(super) const fn phrase(&self) -> impl write::Phrase + use<'_, 'a> {
        use o3::data::bytes::write::Block;
        (Block(&self.text, self.size), self.part)
    }
}
