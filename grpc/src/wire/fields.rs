use crate::wire::varint;

/// the bytes of a message from its next field on; a field is read if it is that one, else nothing moves
pub struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    pub(super) const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    /// what nobody has read
    pub(super) const fn rest(self) -> &'a [u8] {
        self.0
    }

    #[inline(always)]
    fn tail<const NUMBER: u32, const WIRE: u32>(&self) -> Option<&'a [u8]> {
        let (text, size) = const {
            use crate::wire::varint::tag;
            let (text, size) = tag(NUMBER, WIRE);
            &(text.to_le_bytes(), size)
        };
        self.0.strip_prefix(text.get(..*size)?)
    }

    #[inline(always)]
    pub fn number<const NUMBER: u32>(&mut self) -> Option<u64> {
        let number;
        (number, self.0) = varint::read(self.tail::<NUMBER, 0>()?)?;
        Some(number)
    }

    #[inline(always)]
    pub fn four<const NUMBER: u32>(&mut self) -> Option<[u8; 4]> {
        let four;
        (four, self.0) = self.tail::<NUMBER, 5>()?.split_first_chunk()?;
        Some(*four)
    }

    #[inline(always)]
    pub fn eight<const NUMBER: u32>(&mut self) -> Option<[u8; 8]> {
        let eight;
        (eight, self.0) = self.tail::<NUMBER, 1>()?.split_first_chunk()?;
        Some(*eight)
    }

    #[inline(always)]
    fn split<const NUMBER: u32>(&self) -> Option<(&'a [u8], &'a [u8])> {
        let (size, rest) = varint::read(self.tail::<NUMBER, 2>()?)?;
        rest.split_at_checked(size.try_into().ok()?)
    }

    #[inline(always)]
    pub fn part<const NUMBER: u32>(&mut self) -> Option<&'a [u8]> {
        let part;
        (part, self.0) = self.split::<NUMBER>()?;
        Some(part)
    }

    #[inline(always)]
    pub fn text<const NUMBER: u32>(&mut self) -> Option<&'a str> {
        use std::str::from_utf8;
        let (part, rest) = self.split::<NUMBER>()?;
        let text = from_utf8(part).ok()?;
        self.0 = rest;
        Some(text)
    }
}
