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

    #[inline(always)]
    pub(super) const fn sign(self) -> u8 {
        ((self.size & !CODED) >> SIGN) as u8
    }

    #[inline(always)]
    pub(super) const fn is_coded(self) -> bool {
        self.size & CODED != 0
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
