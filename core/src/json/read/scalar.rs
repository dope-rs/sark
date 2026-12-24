pub(super) const TRUE: u32 = u32::from_le_bytes(*b"true");
pub(super) const FALSE: u64 = u64::from_le_bytes(*b"false\0\0\0");
const NULL: u32 = u32::from_le_bytes(*b"null");

#[inline(always)]
fn digits(word: u64) -> usize {
    use o3::proof::decimal::Figures;
    Figures::word(word.to_le_bytes()).1
}

#[inline(always)]
pub(super) fn series(text: &[u8], start: usize) -> Option<usize> {
    let mut at = start;
    loop {
        let rest = text.get(at..)?;
        let Some(bytes) = rest.first_chunk() else {
            return Some(at + few(rest)?.0);
        };
        let word = u64::from_le_bytes(*bytes);
        let end = digits(word);
        let after = word.wrapping_shr((end * 8) as u32) as u8;
        if word as u8 > b'0' && after == b',' {
            at += end + 1;
            continue;
        }
        let Some((len, next)) = finish(rest, word, end, 7) else {
            return (at != start).then(|| at - 1);
        };
        at += len;
        if next as u8 != b',' {
            return Some(at);
        }
        at += 1;
    }
}

#[inline(never)]
fn few(text: &[u8]) -> Option<(usize, u32)> {
    let word = if let Some(first) = text.first_chunk() {
        let low = u32::from_le_bytes(*first);
        let high = u32::from_le_bytes(*text.last_chunk()?);
        u64::from(low) | u64::from(high) << (8 * (text.len() - 4))
    } else {
        u64::from(u16::from_le_bytes(*text.first_chunk()?))
    };
    finish(text, word, digits(word), 7)
}

#[inline(always)]
pub(super) fn scalar<const SPACE: bool>(text: &[u8]) -> Option<(usize, u32)> {
    let Some(bytes) = text.first_chunk() else {
        return few(text);
    };
    let word = u64::from_le_bytes(*bytes);
    finish(text, word, digits(word), 6 - usize::from(SPACE))
}

#[inline(always)]
fn finish(text: &[u8], word: u64, mut end: usize, limit: usize) -> Option<(usize, u32)> {
    if end == 0 {
        if word as u8 != b'-' {
            let len = literal(word as u32, (word >> 32) as u8)?;
            return Some((len, (word >> (8 * len)) as u32));
        }
        let head = word >> 8;
        let count = digits(head);
        if count == 0 || head as u8 == b'0' && count != 1 {
            return None;
        }
        end = count + 1;
    } else if word as u8 == b'0' && end != 1 {
        return None;
    }
    let tail = if end <= limit {
        (word >> (8 * end)) as u32
    } else {
        if end == 8 {
            end += digits(u64::from_le_bytes(*text.get(8..)?.first_chunk()?));
        }
        u32::from_le_bytes(*text.get(end..)?.first_chunk()?)
    };
    if tail as u8 != b'.' {
        return Some((end, tail));
    }
    let frac = text.get(end + 1..)?;
    let count = digits(u64::from_le_bytes(*frac.first_chunk()?));
    if count == 0 {
        return None;
    }
    let tail = u32::from_le_bytes(*frac.get(count..)?.first_chunk()?);
    Some((end + 1 + count, tail))
}

#[inline(always)]
const fn literal(word: u32, fifth: u8) -> Option<usize> {
    match word {
        TRUE | NULL => Some(4),
        _ if word as u64 | (fifth as u64) << 32 == FALSE => Some(5),
        _ => None,
    }
}
