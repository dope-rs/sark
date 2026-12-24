#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Marks(u8);

const fn is_in(set: u128, byte: u8) -> bool {
    byte < 128 && set >> byte & 1 != 0
}

impl Marks {
    pub const CONTROL: Self = Self(1);
    pub const NAME: Self = Self(1 << 1);
    pub const PATH: Self = Self(1 << 2);
    pub const QUERY: Self = Self(1 << 3);
    pub const HOST: Self = Self(1 << 4);
    pub const NONE: Self = Self(0);
    pub const UNSEEN: Self = Self(Self::ALL);
    const ALL: u8 = 31;

    pub(super) const fn new(bits: u8) -> Self {
        Self(bits & Self::ALL)
    }

    pub(super) const fn bits(self) -> u8 {
        self.0
    }

    pub(crate) const fn of(byte: u8) -> Self {
        use crate::{pack::rows::Sort, request::Target};
        let mut marks = Self::NONE;
        if matches!(byte, 0 | b'\r' | b'\n') {
            marks = marks.with(Self::CONTROL);
        }
        if !is_in(Sort::NAME, byte) {
            marks = marks.with(Self::NAME);
        }
        if !is_in(Target::NAME, byte) {
            marks = marks.with(Self::HOST);
        }
        match byte {
            b'?' => marks.with(Self::QUERY),
            _ if is_in(Target::PATH, byte) => marks,
            _ => marks.with(Self::PATH),
        }
    }

    pub const fn with(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn has_any(self, other: Self) -> bool {
        self.0 & other.0 != 0
    }
}
