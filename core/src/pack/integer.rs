use crate::reply;

pub enum Integer {}

impl Integer {
    /// the number whose first byte is taken off already, and what follows it
    #[inline(always)]
    pub fn after(bits: u32, first: u8, rest: &[u8]) -> Option<(u32, &[u8])> {
        let mask = 255u8.checked_shr(8u32.checked_sub(bits)?)?;
        let first = first & mask;
        if first < mask {
            return Some((first.into(), rest));
        }
        match rest {
            [byte @ 0..128, rest @ ..] => Some((u32::from(mask) + u32::from(*byte), rest)),
            _ => Self::more(first, rest),
        }
    }

    #[inline(never)]
    fn more(first: u8, mut rest: &[u8]) -> Option<(u32, &[u8])> {
        let mut n = u64::from(first);
        for shift in [0, 7, 14, 21, 28] {
            let byte = *rest.split_off_first()?;
            n += u64::from(byte & 127) << shift;
            if byte < 128 {
                return Some((n.try_into().ok()?, rest));
            }
        }
        None
    }

    pub(crate) fn rest(number: usize, out: &mut reply::Sheet<'_>) {
        let (bytes, size) = Self::spell(0, 0, number as u64);
        out.run(&bytes[1..size]);
    }

    /// the bytes of a number, and how many of them count
    pub const fn spell(bits: u32, first: u8, number: u64) -> ([u8; 16], usize) {
        let mask = !(u64::MAX << bits);
        let Some(mut left) = number.checked_sub(mask) else {
            return ((first as u128 | number as u128).to_le_bytes(), 1);
        };
        let mut word = first as u128 | mask as u128;
        let mut size = 1;
        while left >= 128 {
            word |= ((left as u8 | 128) as u128) << (8 * size);
            left >>= 7;
            size += 1;
        }
        word |= (left as u128) << (8 * size);
        (word.to_le_bytes(), size + 1)
    }
}
