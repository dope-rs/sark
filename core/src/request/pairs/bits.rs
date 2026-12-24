use crate::{
    head, pack,
    request::{self, pairs::keys},
};
use o3::proof::{outcome, width};

pub(super) const NEAR: usize = 56;
const WIDTH: u32 = 12;
const FIGURES: u64 = 18;
/// the code of `&`, turned over
const AND: u64 = 0x07;

const _: () = assert!(matches!(pack::Huffman::code::<1>(b"&"), Some(([0xf8], 8))));

type Keys = [Option<keys::Key>; request::Keys::MOST];

static DIGITS: [u16; 1 << WIDTH] = {
    let mut digits = [0; 1 << WIDTH];
    let mut at = 0;
    while at < digits.len() {
        let bits = !((at as u64) << (u64::BITS - WIDTH));
        if let Some((one, first)) = digit(bits) {
            digits[at] = match digit(bits << first) {
                Some((two, second)) => entry(one * 10 + two, 2, first + second),
                None => entry(one, 1, first),
            };
        }
        at += 1;
    }
    digits
};

const fn digit(bits: u64) -> Option<(u16, u32)> {
    match pack::Huffman::symbol(bits) {
        (letter @ 48..=57, width) => Some((letter - 48, width)),
        _ => None,
    }
}

const fn entry(value: u16, count: u16, width: u32) -> u16 {
    assert!(width <= WIDTH, "two digits lie in one look");
    value << 8 | count << 6 | width as u16
}

/// the pairs of a query in the code of HPACK and QPACK
pub(in crate::request) struct Bits<'a, const FAR: bool> {
    keys: &'static Keys,
    at: usize,
    coded: pack::Coded<'a>,
    word: u64,
    /// so many bits that nobody has read
    pub(super) left: usize,
    /// what was left in front of the pair that is read
    pair: usize,
}

impl<'a, const FAR: bool> Bits<'a, FAR> {
    #[inline(always)]
    pub(super) fn new(keys: &'static Keys, coded: pack::Coded<'a>, left: usize) -> Self {
        let word = if FAR {
            !coded.bits(coded.end().wrapping_sub(left))
        } else {
            coded.ends(left)
        };
        Self {
            keys,
            at: 0,
            coded,
            word,
            left,
            pair: left,
        }
    }

    #[inline(always)]
    fn pass(&mut self, count: u32) {
        self.left = self.left.wrapping_sub(count as usize);
        self.word = if FAR {
            !self.coded.bits(self.coded.end().wrapping_sub(self.left))
        } else {
            self.word << (count & 63)
        };
    }

    #[inline(always)]
    fn two(&mut self) -> (u64, u64) {
        let entry = u64::from(DIGITS[(self.word >> (u64::BITS - WIDTH)) as usize]);
        self.pass((entry & 63) as u32);
        (entry >> 8, entry >> 6 & 3)
    }

    #[inline(always)]
    fn figures(&mut self) -> Option<i64> {
        let (mut value, mut count) = self.two();
        if count == 0 {
            return None;
        }
        while self.word >> 63 != 0 {
            let (more, figures) = self.two();
            count += figures;
            if figures == 0 || count > FIGURES {
                return None;
            }
            value = value * (90 * figures - 80) + more;
        }
        Some(value as i64)
    }

    /// goes over what ends a pair: `&`, or nothing is left
    #[inline(always)]
    fn end(&mut self) -> Result<(), outcome::Dry> {
        if self.word >> (u64::BITS - 8) == AND {
            self.pass(8);
        } else if self.is_over() {
            self.left = 0;
        } else {
            return Err(outcome::Dry);
        }
        Ok(())
    }

    const fn is_over(&self) -> bool {
        self.left < 8 && self.word == 0
    }

    /// the number that ends a path, and what is left behind its `?`
    #[inline(always)]
    pub(in crate::request) fn part(coded: pack::Coded<'a>, left: usize) -> Option<(i64, usize)> {
        const ASKED: usize = 10;
        let mut bits = Self::new(&[None; request::Keys::MOST], coded, left);
        let number = bits.figures()?;
        if bits.is_over() {
            return Some((number, 0));
        }
        let is_asked = bits.word >> (u64::BITS as usize - ASKED) == 3;
        is_asked.then(|| (number, bits.left - ASKED))
    }
}

impl<'a, const FAR: bool> request::Source<'a> for Bits<'a, FAR> {
    /// whoever asks in another order than that of its keys finds nothing here, and then all in the letters
    #[inline(always)]
    fn open(&mut self, name: &[u8]) -> Result<(), outcome::Dry> {
        let Some(Some(key)) = self.keys.get(self.at) else {
            return Err(outcome::Dry);
        };
        self.at += 1;
        if !key.is_of(name) {
            return Err(outcome::Dry);
        }
        let (word, left) = (self.word, self.left);
        for (code, bits) in key.parts {
            if bits == 0 {
                break;
            }
            if self.word >> (u64::BITS - bits) != code {
                (self.word, self.left) = (word, left);
                return Err(outcome::Dry);
            }
            self.pass(bits);
        }
        self.pair = left;
        Ok(())
    }

    #[inline(always)]
    fn number<T>(&mut self) -> Option<T>
    where
        T: width::Bitwidth,
        T::Naked: TryFrom<i64>,
    {
        let number = self.figures()?;
        self.end().ok()?;
        T::try_from(T::Naked::try_from(number).ok()?).ok()
    }

    fn flag(&mut self) -> Option<bool> {
        None
    }

    /// what is no plain number is for letters, from its pair on
    #[inline(always)]
    fn late<T: request::Param<'a, M>, M>(&mut self) -> head::Slot<T> {
        (self.at, self.left) = (request::Keys::MOST, self.pair);
        head::Slot::Free
    }

    fn field(&mut self) -> Option<(&'a str, &'a [u8])> {
        None
    }
}
