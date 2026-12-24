use o3::data::bytes::scan;
use sark::head;

const MOST: u64 = u64::MAX >> 1;

/// how far a body in chunks has been read
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunks {
    left: u64,
    border: Border,
}

/// what stands behind the bytes of a chunk, as wide as their number: a copy has no holes
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u64)]
enum Border {
    Size,
    Break,
    Trailer,
}

impl Chunks {
    pub const NEW: Self = Self {
        left: 0,
        border: Border::Size,
    };

    pub(super) fn back(&mut self, count: u64) {
        self.left += count;
    }

    /// the bytes and what follows their end, if all of them stand here in one chunk
    pub(super) fn whole(mut self, text: &[u8]) -> Option<(&[u8], &[u8])> {
        let mut body = &text[..0];
        let mut rest = text;
        loop {
            let chunk;
            (chunk, rest) = self.next(rest).ok()?;
            match chunk {
                crate::Chunk::Data(part) if body.is_empty() => body = part,
                crate::Chunk::End => return Some((body, rest)),
                _ => return None,
            }
        }
    }

    pub fn read<'a>(
        &mut self,
        window: &'a [u8],
    ) -> Result<(crate::Chunk<'a>, usize), sark::Refusal> {
        let (chunk, rest) = self.next(window)?;
        Ok((chunk, window.len() - rest.len()))
    }

    /// what stands in front, and what follows it
    #[inline(always)]
    fn next<'a>(
        &mut self,
        mut rest: &'a [u8],
    ) -> Result<(crate::Chunk<'a>, &'a [u8]), sark::Refusal> {
        while !rest.is_empty() {
            if self.left != 0 {
                let size = self.left.min(rest.len() as u64);
                self.left -= size;
                let (part, rest) = rest.split_at(size as usize);
                return Ok((crate::Chunk::Data(part), rest));
            }
            match self.border {
                Border::Size => {
                    let Some((size, tail)) = size(rest)? else {
                        return open(rest);
                    };
                    self.left = size;
                    self.border = if size == 0 {
                        Border::Trailer
                    } else {
                        Border::Break
                    };
                    rest = tail;
                }
                Border::Break => match rest {
                    [b'\r', b'\n', tail @ ..] => {
                        rest = tail;
                        self.border = Border::Size;
                    }
                    [b'\r'] => break,
                    _ => return Err(sark::Refusal::Bad),
                },
                Border::Trailer => {
                    use crate::Reader;
                    let mut lines = Reader::new(rest);
                    loop {
                        use crate::Fault;
                        if let Some(tail) = lines.over() {
                            return Ok((crate::Chunk::End, tail));
                        }
                        let line = lines.rest();
                        match lines.line() {
                            Ok(_) if line.len() - lines.rest().len() > head::LIMIT => {
                                return Err(sark::Refusal::Head);
                            }
                            Ok(_) => {}
                            Err(Fault::More) => return open(line),
                            Err(_) => return Err(sark::Refusal::Bad),
                        }
                    }
                }
            }
        }
        Ok((crate::Chunk::More, rest))
    }
}

/// a line whose end has not come: it has as many letters as a head and no more
#[cold]
fn open(line: &[u8]) -> Result<(crate::Chunk<'_>, &[u8]), sark::Refusal> {
    if line.len() >= head::LIMIT {
        return Err(sark::Refusal::Head);
    }
    Ok((crate::Chunk::More, line))
}

/// the size in front of a chunk and what follows its line, nothing while that has not come whole
fn size(text: &[u8]) -> Result<Option<(u64, &[u8])>, sark::Refusal> {
    use o3::data::bytes::scan::Hex;
    let mut rest = text;
    let mut size = 0;
    while let [byte, tail @ ..] = rest
        && let Ok(hex) = Hex::parse(*byte)
    {
        if size > MOST >> 4 {
            return Err(sark::Refusal::Bad);
        }
        size = size << 4 | u64::from(hex.get());
        rest = tail;
    }
    if rest.len() == text.len() {
        return Err(sark::Refusal::Bad);
    }
    let tail = match rest {
        [b'\r', b'\n', tail @ ..] => Some(tail),
        _ => more(text, rest)?,
    };
    Ok(tail.map(|tail| (size, tail)))
}

/// what follows the line of a size with something behind it, nothing while that has not come whole
#[cold]
fn more<'a>(line: &[u8], text: &'a [u8]) -> Result<Option<&'a [u8]>, sark::Refusal> {
    use o3::data::bytes::scan::PRINT;
    let is_more = matches!(text, [] | [b';' | b' ' | b'\t' | b'\r', ..]);
    let (text, end) = scan::Class::<{ PRINT | 1 << b'\t' }, false>::cut(text);
    match end {
        [b'\r', b'\n', tail @ ..] if line.len() - tail.len() > head::LIMIT => {
            Err(sark::Refusal::Head)
        }
        [b'\r', b'\n', tail @ ..] if is_more && is_valid(text) => Ok(Some(tail)),
        [] | [b'\r'] if is_more => Ok(None),
        _ => Err(sark::Refusal::Bad),
    }
}

/// is this what may stand behind the size of a chunk
fn is_valid(mut text: &[u8]) -> bool {
    while !text.is_empty() {
        use sark::head::Name;
        let [b';', rest @ ..] = text.trim_ascii_start() else {
            return false;
        };
        let (name, rest) = scan::Class::<{ Name::TOKEN }, true>::cut(rest.trim_ascii_start());
        if name.is_empty() {
            return false;
        }
        text = rest;
        if let [b'=', value @ ..] = rest.trim_ascii_start() {
            text = match value.trim_ascii_start() {
                [b'"', rest @ ..] => {
                    let mut quoted = rest;
                    loop {
                        quoted = match quoted {
                            [b'"', tail @ ..] => break tail,
                            [b'\\', _, tail @ ..] => tail,
                            [_, tail @ ..] => tail,
                            [] => return false,
                        };
                    }
                }
                value => {
                    let (token, tail) = scan::Class::<{ Name::TOKEN }, true>::cut(value);
                    if token.is_empty() {
                        return false;
                    }
                    tail
                }
            };
        }
    }
    true
}
