/// where each byte says whether another one follows it
const MORE: u64 = 0x8080_8080_8080_8080;

/// a number of seven bits a byte, and what stands behind it
#[inline(always)]
pub(super) fn read(bytes: &[u8]) -> Option<(u64, &[u8])> {
    match bytes {
        [low @ 0..0x80, rest @ ..] => Some((u64::from(*low), rest)),
        _ => long(bytes),
    }
}

fn long(bytes: &[u8]) -> Option<(u64, &[u8])> {
    if let Some(eight) = bytes.first_chunk() {
        let eight = u64::from_le_bytes(*eight);
        let ends = !eight & MORE;
        if ends != 0 {
            let size = ends.trailing_zeros() as usize / 8 + 1;
            let word = eight & (ends ^ ends.wrapping_sub(1)) & !MORE;
            let word = (word & 0x007f_007f_007f_007f) | (word & 0x7f00_7f00_7f00_7f00) >> 1;
            let word = (word & 0x0000_3fff_0000_3fff) | (word & 0x3fff_0000_3fff_0000) >> 2;
            let word = (word & 0x0fff_ffff) | (word & 0x0fff_ffff_0000_0000) >> 4;
            return Some((word, bytes.get(size..)?));
        }
    }
    let mut word = 0;
    for (at, byte) in bytes.iter().enumerate().take(10) {
        word |= u64::from(byte & 0x7f) << (7 * at);
        if *byte < 0x80 {
            let is_word = at < 9 || *byte < 2;
            return if is_word {
                Some((word, bytes.get(at + 1..)?))
            } else {
                None
            };
        }
    }
    None
}

/// the bytes of a number, and how many they are
#[inline(always)]
pub(super) const fn write(value: u64) -> (u128, usize) {
    if value < 0x80 {
        (value as u128, 1)
    } else {
        wide(value)
    }
}

const fn wide(value: u64) -> (u128, usize) {
    let size = (70 - value.leading_zeros() as usize) / 7;
    let word = (value & 0x0fff_ffff) | (value & 0x00ff_ffff_f000_0000) << 4;
    let word = (word & 0x0000_3fff_0000_3fff) | (word & 0x0fff_c000_0fff_c000) << 2;
    let word = (word & 0x007f_007f_007f_007f) | (word & 0x3f80_3f80_3f80_3f80) << 1;
    let rest = (value >> 56 & 0x7f) | value >> 63 << 8;
    let text = word as u128 | (rest as u128) << 64;
    let more = (MORE as u128 | (MORE as u128) << 64) & ((1 << (8 * (size - 1))) - 1);
    (text | more, size)
}

/// what stands in front of a field: its number, and how it lies there
pub(super) const fn tag(number: u32, wire: u32) -> (u128, usize) {
    write((number << 3 | wire) as u64)
}
