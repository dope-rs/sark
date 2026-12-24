use crate::json::{
    derive,
    read::{self, look, scalar},
    zone,
};

const WIDTH: usize = 64;
const SMALL: usize = 4 * WIDTH;
const COLON: u16 = u16::from_le_bytes(*b"\":");

type Hit = look::Read<(Option<usize>, usize)>;

enum Stop {
    Field(usize, usize),
    Key(usize),
    Skip(usize),
    Rest(usize),
}

struct Flat<'p, 'a> {
    ahead: &'p mut read::string::Ahead<'a>,
    size: usize,
    base: usize,
    bits: u64,
    later: u64,
    zone: zone::Zone,
}

impl<'p, 'a> Flat<'p, 'a> {
    #[inline(always)]
    fn new(ahead: &'p mut read::string::Ahead<'a>, open: usize) -> Self {
        let mut flat = Self {
            size: ahead.as_bytes().len(),
            ahead,
            base: open - open % WIDTH,
            bits: 0,
            later: 0,
            zone: zone::Zone::default(),
        };
        let [here, later] = flat.ahead.marks(open);
        flat.bits = flat.shut(here);
        flat.later = flat.shut(later);
        flat
    }

    #[inline(always)]
    const fn shut(&mut self, marks: u64) -> u64 {
        marks & !self.zone.next(marks)
    }

    #[inline(always)]
    fn next(&mut self) -> Option<usize> {
        while self.bits == 0 {
            self.base += WIDTH;
            if self.base >= self.size {
                return None;
            }
            self.bits = self.later;
            let marks = self.ahead.advance();
            self.later = self.shut(marks);
        }
        let at = self.base + self.bits.trailing_zeros() as usize;
        self.bits &= self.bits - 1;
        Some(at)
    }

    #[inline(never)]
    fn walk<const SPACE: bool>(
        ahead: &'p mut read::string::Ahead<'a>,
        mut from: usize,
        names: &derive::Names,
        room: usize,
    ) -> Stop {
        let text = ahead.as_bytes();
        let mut flat = Self::new(ahead, from - 1);
        let step = 2 + usize::from(SPACE);
        let pair = const { u32::from_le_bytes(if SPACE { *b"\": \"" } else { *b"\":\"\0" }) };
        let comma = const { u32::from_le_bytes(if SPACE { *b"\", \"" } else { *b"\",\"\0" }) };
        let mask = if SPACE { 0xff_ffff } else { 0xffff };
        while let Some(end) = flat.next() {
            let start = end.wrapping_sub(1);
            let word = if SPACE {
                let Some(word) = text.get(start..).and_then(<[u8]>::first_chunk) else {
                    return Stop::Key(from);
                };
                u64::from_le_bytes(*word)
            } else {
                let Some(word) = text.get(start..).and_then(<[u8]>::first_chunk) else {
                    return Stop::Key(from);
                };
                u64::from(u32::from_le_bytes(*word))
            };
            let gap = (word >> 8) as u32 & (mask << 8 | 255);
            if names.is_wanted(word as u8) {
                if gap as u16 != COLON {
                    return Stop::Key(from);
                }
                if let Some(at) = names.find(text, from, end) {
                    return Stop::Field(at, end + 2);
                }
            }
            if gap == pair {
                let Some(stop) = flat.next() else {
                    return Stop::Skip(end + 2);
                };
                if let Some(word) = text.get(stop..).and_then(<[u8]>::first_chunk)
                    && u32::from_le_bytes(*word) & (mask << 8 | 255) == comma
                {
                    from = stop + step + 1;
                    continue;
                }
                return if text.get(stop) == Some(&b'"') {
                    Stop::Rest(stop + 1)
                } else {
                    Stop::Skip(end + 2)
                };
            }
            if gap & mask != pair & mask {
                return Stop::Key(from);
            }
            let Some(value) = text.get(end + step..) else {
                return Stop::Skip(end + 2);
            };
            let (stop, tail) = if let Some((len, tail)) = scalar::scalar::<SPACE>(value) {
                (end + step + len, tail)
            } else if matches!(value, [b'[' | b'{', ..]) {
                let Some(stop) = flat.nested(text, end + step, room) else {
                    return Stop::Skip(end + 2);
                };
                let Some(tail) = text.get(stop..).and_then(<[u8]>::first_chunk) else {
                    return Stop::Rest(stop);
                };
                (stop, u32::from_le_bytes(*tail))
            } else {
                return Stop::Skip(end + 2);
            };
            if tail & mask != comma >> 8 {
                use crate::json::read::look::ends;
                return if ends(tail as u8) {
                    Stop::Rest(stop)
                } else {
                    Stop::Skip(end + 2)
                };
            }
            from = stop + step;
        }
        Stop::Key(from)
    }

    #[inline(always)]
    fn nested(&mut self, text: &[u8], mut at: usize, room: usize) -> Option<usize> {
        let mut stack = 1u128;
        let limit = 1u128 << room;
        loop {
            match *text.get(at)? {
                byte @ (b'[' | b'{') => {
                    if stack >= limit {
                        return None;
                    }
                    at += 1;
                    if *text.get(at)? != byte + 2 {
                        stack = stack << 1 | u128::from(byte == b'{');
                        if byte == b'{' {
                            at = self.field(text, at)?;
                        }
                        continue;
                    }
                    at += 1;
                }
                b'"' => {
                    let end = self.next()?;
                    if *text.get(end)? != b'"' {
                        return None;
                    }
                    at = end + 1;
                }
                _ if stack & 1 == 0 => {
                    use crate::json::read::scalar::series;
                    at = series(text, at)?;
                }
                b'0'..=b'9' if matches!(text.get(at + 1), Some(b'}' | b',')) => at += 1,
                _ => at += scalar::scalar::<false>(text.get(at..)?)?.0,
            }
            while stack != 1 {
                let byte = *text.get(at)?;
                at += 1;
                if byte == b',' {
                    if stack & 1 != 0 {
                        at = self.field(text, at)?;
                    }
                    break;
                }
                if byte != b']' + (stack as u8 & 1) * 32 {
                    return None;
                }
                stack >>= 1;
            }
            if stack == 1 {
                return Some(at);
            }
        }
    }

    #[inline(always)]
    fn field(&mut self, text: &[u8], at: usize) -> Option<usize> {
        if *text.get(at)? != b'"' {
            return None;
        }
        let end = self.next()?;
        text.get(end..)?.starts_with(b"\":").then_some(end + 2)
    }
}

#[inline(never)]
pub(super) fn run(
    ahead: &mut read::string::Ahead<'_>,
    mut from: usize,
    names: &derive::Names,
    room: usize,
) -> Hit {
    let text = ahead.as_bytes();
    if text.len() < SMALL {
        let (found, stop) = one(ahead, from, names, room)?;
        from = match text.get(stop..).unwrap_or_default() {
            [b',', b'"', ..] => stop + 2,
            [b',', b' ', b'"', ..] => stop + 3,
            _ => return Ok((found, stop)),
        };
        let end = from + ahead.cut(from).map_or(0, str::len);
        if found.is_some() || names.is_wanted(look::byte(text, end.wrapping_sub(1))) {
            return Ok((found, stop));
        }
    }
    let stop = if look::byte(text, from - 2) == b' ' {
        Flat::walk::<true>(ahead, from, names, room)
    } else {
        Flat::walk::<false>(ahead, from, names, room)
    };
    match stop {
        Stop::Field(at, next) => Ok((Some(at), next)),
        Stop::Key(from) => key(ahead, from, names, room),
        Stop::Rest(next) => Ok((None, next)),
        Stop::Skip(next) => Ok((None, look::pass(ahead, next, room)?)),
    }
}

#[inline(never)]
fn one(
    ahead: &mut read::string::Ahead<'_>,
    from: usize,
    names: &derive::Names,
    room: usize,
) -> Hit {
    use crate::json::read::look::{is_here, solid};
    let text = ahead.as_bytes();
    let end = from + ahead.cut(from).map_or(0, str::len);
    if !is_here(text, end, "\":") {
        return key(ahead, from, names, room);
    }
    if names.is_wanted(look::byte(text, end.wrapping_sub(1)))
        && let Some(at) = names.find(text, from, end)
    {
        return Ok((Some(at), end + 2));
    }
    let at = solid(text, end + 2);
    if look::byte(text, at) == b'"' {
        let stop = at + 1 + ahead.cut(at + 1).map_or(0, str::len);
        if look::byte(text, stop) == b'"' {
            return Ok((None, stop + 1));
        }
    }
    Ok((None, look::pass(ahead, at, room)?))
}

#[inline(never)]
fn key(
    ahead: &mut read::string::Ahead<'_>,
    from: usize,
    names: &derive::Names,
    room: usize,
) -> Hit {
    let text = ahead.as_bytes();
    let run = ahead.cut(from).unwrap_or_default();
    let end = from + run.len();
    let (found, at) = if look::byte(text, end) == b'"' {
        (names.find(text, from, end), end + 1)
    } else {
        use crate::json::read::string;
        let (name, at) = string::string(ahead, from, run)?;
        (names.find(name.as_bytes(), 0, name.len()), at)
    };
    use crate::json::read::look::find;
    let at = find(text, b':', at)?;
    if found.is_some() {
        return Ok((found, at));
    }
    Ok((None, look::pass(ahead, at, room)?))
}
