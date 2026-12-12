pub(crate) mod raw;

use crate::payload::response::{Encode, encoded};
use o3::{
    base::num::bounded,
    buffer::{
        self,
        write::{Init, consume},
    },
};
use std::{fmt::NumBuffer, num::NonZero};

pub struct Decimal<const SHORT: bool = false>(raw::Digits<SHORT>);

impl Decimal {
    pub fn from_bounded<const MIN: u32, const MAX: u32>(
        value: bounded::raw::U32<MIN, MAX>,
    ) -> Self {
        let value = value.get();
        if const { MAX >= 1_000_000 } {
            return Self::new(u64::from(value));
        }
        let extra = usize::from(MIN >= 10 || (MAX >= 10 && value >= 10))
            + usize::from(MIN >= 100 || (MAX >= 100 && value >= 100))
            + usize::from(MIN >= 1_000 || (MAX >= 1_000 && value >= 1_000))
            + usize::from(MIN >= 10_000 || (MAX >= 10_000 && value >= 10_000))
            + usize::from(MIN >= 100_000 || (MAX >= 100_000 && value >= 100_000));
        Self(raw::Digits {
            value: u64::from(value),
            width: NonZero::<usize>::MIN.saturating_add(extra),
        })
    }

    pub fn new(value: u64) -> Self {
        Self(raw::Digits {
            value,
            width: NonZero::<usize>::MIN
                .saturating_add((NonZero::<u64>::MIN | value).ilog10() as usize),
        })
    }

    pub fn tabled(value: u64) -> Self {
        const POWERS: [u64; 20] = {
            let mut powers = [1; 20];
            let mut index = 1;
            while index < powers.len() {
                powers[index] = powers[index - 1] * 10;
                index += 1;
            }
            powers
        };
        let least = value | 1;
        let floor = (((u64::BITS - least.leading_zeros()) * 1233) >> 12) as usize;
        Self(raw::Digits {
            value,
            width: NonZero::<usize>::MIN
                .saturating_add(floor - usize::from(least < POWERS[floor])),
        })
    }
}

impl Decimal<true> {
    pub fn short(value: bounded::raw::U32<0, 99>) -> Self {
        let raw::Digits { value, width } = Decimal::from_bounded(value).0;
        Self(raw::Digits { value, width })
    }
}

impl<const SHORT: bool> Decimal<SHORT> {
    pub fn prepared(self) -> impl encoded::raw::Prepared {
        self.0
    }

    pub const fn width(&self) -> usize {
        self.0.width.get()
    }

    pub fn digits(&self) -> impl buffer::raw::Initializer + '_ {
        &self.0
    }
}

impl<const SHORT: bool> Encode for Decimal<SHORT> {
    const MAX_LEN: usize = if SHORT { 2 } else { 20 };

    fn initializer(&self) -> Option<impl buffer::raw::Initializer + '_> {
        Some(self.digits())
    }

    fn encode<W: Init<Error = consume::Error>>(self, out: &mut W) -> Result<(), consume::Error> {
        out.try_init(&self.0)
    }
}

pub const PAIRS: [[u8; 2]; 100] = {
    let mut pairs = [[0; 2]; 100];
    let mut value = 0;
    while value < pairs.len() {
        pairs[value] = [b'0' + (value / 10) as u8, b'0' + (value % 10) as u8];
        value += 1;
    }
    pairs
};

pub(crate) const fn decimal_length(length: usize) -> ([u8; 20], usize) {
    let mut digits = [0; 20];
    let start = 20 - raw::write(length as u64, &mut digits).len();
    (digits, start)
}

pub trait Wire<B> {
    /// Returns the decimal bytes, preserving any padding in a byte array.
    fn decimal(self, buf: &mut B) -> &[u8];
}

impl Wire<[u8; 10]> for u32 {
    fn decimal(self, buf: &mut [u8; 10]) -> &[u8] {
        raw::write(u64::from(self), buf)
    }
}

impl Wire<[u8; 20]> for usize {
    fn decimal(self, buf: &mut [u8; 20]) -> &[u8] {
        raw::write(self as u64, buf)
    }
}

impl Wire<NumBuffer<u64>> for u64 {
    fn decimal(self, digits: &mut NumBuffer<u64>) -> &[u8] {
        if self < 100 {
            let pair = &PAIRS[self as usize];
            if self < 10 { &pair[1..] } else { pair }
        } else {
            self.format_into(digits).as_bytes()
        }
    }
}

impl<const MIN: u32, const MAX: u32> Wire<NumBuffer<u64>> for bounded::raw::NonZeroU32<MIN, MAX> {
    fn decimal(self, digits: &mut NumBuffer<u64>) -> &[u8] {
        if const { MAX < 100 } {
            let pair = raw::short(self, &PAIRS);
            if self.get() < 10 { &pair[1..] } else { pair }
        } else {
            u64::from(self.get()).decimal(digits)
        }
    }
}

const _: () = assert!(usize::BITS <= u64::BITS);
