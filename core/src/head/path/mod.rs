pub(super) mod asked;
mod code;
pub(super) mod found;
pub(super) mod look;
pub(super) mod paths;
mod tree;

const NEAR: usize = u128::BITS as usize;

/// a path of a program, and its code: it is found by it, no letter is read
#[derive(Clone, Copy, Debug)]
pub struct Path {
    open: End,
    whole: End,
    mark: u64,
    pub(crate) text: &'static str,
    pub at: u16,
    /// its page reads what stands behind it, a query or the rest
    reads: bool,
    is_open: bool,
    code: code::Code,
}

const _: () = assert!(size_of::<Path>() == 256);

#[derive(Clone, Copy, Debug)]
struct End {
    head: u128,
    mask: u128,
    least: usize,
}

/// where a code stands beside the one of a path
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Whole,
    /// it goes on with a query, or with the rest of an open one
    Asked,
    Less,
    /// it begins with it
    Inner,
    More,
}

const fn upper(bits: usize) -> u128 {
    !u128::MAX.unbounded_shr(bits as u32)
}

impl End {
    const NEVER: usize = usize::MAX;

    const fn new(code: &[u8; code::MOST], bits: usize) -> Self {
        let mut near = [0; NEAR / 8];
        near.copy_from_slice(code.split_at(NEAR / 8).0);
        Self {
            head: (u128::from_be_bytes(near) & upper(bits)).swap_bytes(),
            mask: upper(bits).swap_bytes(),
            least: bits.div_ceil(8),
        }
    }

    const fn is_at(&self, near: u128) -> bool {
        (near ^ self.head) & self.mask == 0
    }
}

impl Path {
    const QUERY: u32 = 0x3fc;
    const MORE: usize = 10;

    pub const fn new(at: u16, text: &'static str, reads: bool) -> Self {
        Self::code(at, text, reads, false)
    }

    /// every path that begins with `front`, whose rest is a part of it
    pub const fn open(at: u16, front: &'static str, reads: bool) -> Self {
        Self::code(at, front, reads, true)
    }

    const fn code(at: u16, text: &'static str, reads: bool, is_open: bool) -> Self {
        use crate::pack::{Huffman, rows::Entry};
        let never = End::new(&code::Code::NONE.text, NEAR);
        let mut path = Self {
            open: never,
            whole: never,
            mark: Entry::path(text),
            text,
            at,
            reads,
            is_open,
            code: code::Code::NONE,
        };
        let Some((code, bits)) = Huffman::code::<{ code::MOST }>(text.as_bytes()) else {
            return path;
        };
        if !is_plain(text.as_bytes()) || bits + Self::MORE > 8 * code::MOST {
            return path;
        }
        let mut asked = code;
        let mut at = 0;
        while at < Self::MORE {
            let bit = Self::QUERY >> (Self::MORE - 1 - at) & 1;
            asked[(bits + at) / 8] |= (bit as u8) << (7 - (bits + at) % 8);
            at += 1;
        }
        let code = code::Code::new(code, bits);
        path.whole = End::new(&code.text, bits.next_multiple_of(8));
        path.open = End::new(&asked, bits + Self::MORE);
        if is_open {
            path.whole.least = End::NEVER;
            path.open = End::new(&code.text, bits);
        }
        path.code = code;
        path
    }

    const fn head(&self) -> u128 {
        self.whole.head.swap_bytes()
    }

    pub(crate) const fn mark(&self) -> u64 {
        self.mark
    }

    const fn is_read(&self) -> bool {
        self.reads
    }

    /// is `other` this front and figures behind it
    const fn is_front(&self, other: &Self) -> bool {
        let (own, text) = (self.text.as_bytes(), other.text.as_bytes());
        if text.len() <= own.len() {
            return false;
        }
        let mut at = 0;
        while at < text.len() {
            let is_same = if at < own.len() {
                text[at] == own[at]
            } else {
                text[at].is_ascii_digit()
            };
            if !is_same {
                return false;
            }
            at += 1;
        }
        true
    }

    const fn is_never(&self) -> bool {
        self.bits() == 0
    }

    pub(crate) const fn is_open(&self) -> bool {
        self.is_open
    }

    const fn size(&self) -> usize {
        self.whole.least
    }

    const fn sure(&self) -> usize {
        if self.is_open {
            self.bits()
        } else {
            self.bits().next_multiple_of(8)
        }
    }

    const fn bits(&self) -> usize {
        self.code.bits()
    }

    pub(crate) const fn from(&self) -> usize {
        self.bits() + Self::MORE
    }

    /// is `code` this path, without a query or with one
    #[inline(always)]
    fn side(&self, code: &[u8], near: u128) -> Option<Side> {
        let is_far = self.bits() > NEAR - Self::MORE;
        if code.len() == self.size() {
            if self.whole.is_at(near) && (!is_far || self.is_text(code)) {
                return Some(Side::Whole);
            }
        } else if self.open.is_at(near) && !is_far && code.len() >= self.open.least {
            return Some(Side::Asked);
        }
        None
    }

    #[cold]
    #[inline(never)]
    fn order(&self, code: &[u8], near: u128) -> Side {
        let mask = upper(self.bits());
        let (near, own) = (near.swap_bytes() & mask, self.head() & mask);
        let side = if near < own {
            Side::Less
        } else if near > own {
            Side::More
        } else if self.bits() > NEAR - Self::MORE {
            self.far(code)
        } else {
            Side::Inner
        };
        match side {
            Side::Less | Side::More => side,
            _ if !self.is_open => side,
            _ if code.len() >= self.open.least => Side::Asked,
            _ => Side::Inner,
        }
    }

    fn is_text(&self, code: &[u8]) -> bool {
        const BOTH: usize = NEAR / 4;
        self.code.text.get(..self.size()).is_some_and(|own| {
            own.len() == code.len()
                && own.last_chunk::<{ NEAR / 8 }>() == code.last_chunk()
                && (own.len() <= BOTH || own == code)
        })
    }

    fn far(&self, code: &[u8]) -> Side {
        use std::cmp::Ordering;
        let whole = self.bits() / 8;
        let past = u32::MAX >> (self.bits() % 8);
        let last = |text: &[u8]| {
            let bits = text.iter().skip(whole).chain(&[0xff; 4]).take(4);
            bits.fold(0, |all, byte| all << 8 | u32::from(*byte))
        };
        let (own, its) = (last(&self.code.text) & !past, last(code));
        let size = whole.min(code.len());
        let order = code.get(..size).cmp(&self.code.text.get(..size));
        match order.then((its & !past).cmp(&own)) {
            Ordering::Less => Side::Less,
            Ordering::Greater => Side::More,
            Ordering::Equal => {
                let is_whole = code.len() == self.size() && its == own | past;
                let more = its << (self.bits() % 8) >> (u32::BITS - Self::MORE as u32);
                if is_whole {
                    Side::Whole
                } else if more == Self::QUERY {
                    Side::Asked
                } else {
                    Side::Inner
                }
            }
        }
    }
}

const fn is_plain(text: &[u8]) -> bool {
    let mut at = 0;
    while at < text.len() {
        use crate::request::Target;
        use o3::data::bytes::scan::Class;
        if Class::<{ Target::PATH }, true>::parse(text[at]).is_err() {
            return false;
        }
        at += 1;
    }
    matches!(text, [b'/', ..])
}
