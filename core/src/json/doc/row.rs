/// a sign of the text and what stands behind it: so many bytes, or so many rows if it is an item of a deep list
#[derive(Clone, Copy)]
pub(super) struct Row {
    from: u32,
    size: u32,
}

const SIGN: u32 = 24;
const CODED: u32 = 1 << 31;

impl Row {
    pub(super) const BLANK: Self = Self { from: 0, size: 0 };
    /// an item that was cut off
    pub(super) const VOID: Self = Self {
        from: 0,
        size: Self::MOST,
    };
    pub(super) const MOST: u32 = (1 << SIGN) - 1;

    #[inline(always)]
    pub(super) const fn new(from: u32, len: u32, sign: u8) -> Self {
        let size = len | (sign as u32) << SIGN;
        Self { from, size }
    }

    #[inline(always)]
    pub(super) const fn from(self) -> usize {
        self.from as usize
    }

    #[inline(always)]
    pub(super) const fn len(self) -> usize {
        (self.size & Self::MOST) as usize
    }

    pub(super) const fn is_void(self) -> bool {
        self.len() == Self::MOST as usize
    }

    #[inline(always)]
    pub(super) const fn sign(self) -> u8 {
        ((self.size & !CODED) >> SIGN) as u8
    }

    #[inline(always)]
    pub(super) const fn is_coded(self) -> bool {
        self.size & CODED != 0
    }

    /// a text between quotes
    pub(super) fn string(text: &str) -> Self {
        let is_coded = text
            .bytes()
            .any(|byte| matches!(byte, ..b' ' | b'"' | b'\\'));
        Self::BLANK.signed(b':').coded(text.len() + 2, is_coded)
    }

    /// the same letters, which stand elsewhere now
    pub(super) const fn at(self, from: usize) -> Self {
        Self {
            from: from as u32,
            ..self
        }
    }

    pub(super) fn coded(self, len: usize, is_coded: bool) -> Self {
        let sign = self.sign() | u8::from(is_coded) << 7;
        Self::new(self.from, len as u32, sign)
    }

    #[inline(always)]
    pub(super) const fn signed(self, sign: u8) -> Self {
        let size = self.size & (CODED | Self::MOST) | (sign as u32) << SIGN;
        Self { size, ..self }
    }
}

const _: () = assert!(size_of::<Row>() == 8);
