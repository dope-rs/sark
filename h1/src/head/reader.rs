use crate::head::names;
use o3::data::bytes::scan;
use std::ops;

/// what is wrong with a head
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    /// not all of it has come
    More,
    Bad,
    Expect,
}

/// the lines of a head that nobody has read, and what stands behind them
#[derive(Clone, Copy, Debug)]
pub(crate) struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    /// the letters of a line, a tab is none of them
    pub(crate) const LINE: u128 = !(u32::MAX as u128);

    pub(crate) const fn new(lines: &'a [u8]) -> Self {
        Self(lines)
    }

    /// is there an end of a head behind the first `seen` bytes
    pub(crate) fn has_end(window: &[u8], seen: usize) -> bool {
        use o3::data::bytes::scan::Hit;
        let mut rest = window.get(seen.saturating_sub(3)..).unwrap_or(window);
        while let Ok(line) = Hit::find(rest, b"\n") {
            rest = line.parts().2;
            if rest.starts_with(b"\r\n") {
                return true;
            }
        }
        false
    }

    pub(crate) const fn rest(&self) -> &'a [u8] {
        self.0
    }

    /// what stands behind the lines, if none is left
    pub(crate) fn over(&self) -> Option<&'a [u8]> {
        self.0.strip_prefix(b"\r\n")
    }

    /// passes the lines that nobody asks for: whose line stands here now, or else what stands behind them all
    #[inline(always)]
    pub(crate) fn find<'p>(
        &mut self,
        names: &'p crate::Names,
    ) -> Result<ops::ControlFlow<&'a [u8], &'p names::Entry>, Fault> {
        match owner(self.0, names) {
            Ok(owner) => Ok(owner),
            Err(front) => self.skip(front, names),
        }
    }

    #[inline(never)]
    fn skip<'p>(
        &mut self,
        mut front: u128,
        names: &'p crate::Names,
    ) -> Result<ops::ControlFlow<&'a [u8], &'p names::Entry>, Fault> {
        let mut line = self.0;
        loop {
            let text = match plain(line, front) {
                Some(text) => text,
                None => {
                    name(line)?;
                    line
                }
            };
            line = cut(text)?.1;
            front = match owner(line, names) {
                Ok(owner) => {
                    self.0 = line;
                    return Ok(owner);
                }
                Err(front) => front,
            };
        }
    }

    /// passes the line that stands here
    pub(crate) fn line(&mut self) -> Result<(&'a [u8], &'a [u8]), Fault> {
        let name = name(self.0)?;
        Ok((name, self.value(name.len() + 1)?))
    }

    /// passes the line that stands here, and gives what it says behind so many letters
    #[inline(always)]
    pub(crate) fn value(&mut self, from: usize) -> Result<&'a [u8], Fault> {
        let value;
        (value, self.0) = cut(self.0.get(from..).unwrap_or_default())?;
        Ok(bare(value))
    }
}

/// whose line this is, or what stands behind the lines, the first letters of one that nobody asks for
#[inline(always)]
fn owner<'a, 'p>(
    line: &'a [u8],
    names: &'p crate::Names,
) -> Result<ops::ControlFlow<&'a [u8], &'p names::Entry>, u128> {
    if let Some(rest) = line.strip_prefix(b"\r\n") {
        return Ok(ops::ControlFlow::Break(rest));
    }
    let front = front(line);
    match names.find(front, line) {
        Some(entry) => Ok(ops::ControlFlow::Continue(entry)),
        None => Err(front),
    }
}

/// this line without its end, and what stands behind it
#[inline(always)]
fn cut(line: &[u8]) -> Result<(&[u8], &[u8]), Fault> {
    let (text, rest) = scan::Class::<{ Reader::LINE }, false>::cut(line);
    match rest.strip_prefix(b"\r\n") {
        Some(behind) => Ok((text, behind)),
        None => odd(line, rest),
    }
}

/// the same of a line that does not end with its letters: a tab stands in it, or a fault
#[cold]
fn odd<'a>(line: &'a [u8], mut rest: &'a [u8]) -> Result<(&'a [u8], &'a [u8]), Fault> {
    loop {
        match rest {
            [b'\r', b'\n', behind @ ..] => {
                return Ok((line.split_at(line.len() - rest.len()).0, behind));
            }
            [b'\t', more @ ..] => rest = scan::Class::<{ Reader::LINE }, false>::cut(more).1,
            [] | [b'\r'] => return Err(Fault::More),
            _ => return Err(Fault::Bad),
        }
    }
}

/// a value without the blanks around it, no other letter of a line is as small
#[inline(always)]
fn bare(mut value: &[u8]) -> &[u8] {
    while let [(..=b' '), rest @ ..] = value {
        value = rest;
    }
    while let [rest @ .., (..=b' ')] = value {
        value = rest;
    }
    value
}

/// a line whose name is one of letters, figures and hyphens, behind the first ones if they are all of the name
#[inline(always)]
fn plain(line: &[u8], front: u128) -> Option<&[u8]> {
    use o3::data::bytes::scan::ALNUM;
    type Name = scan::Class<{ ALNUM | 1 << b'-' }, true>;
    let fence = Name::fence::<b':'>(&front.to_le_bytes());
    if fence.is_shut::<1>() {
        return Some(line);
    }
    let rest = line.get(16..)?;
    let more = Name::fence::<b':'>(rest.first_chunk()?);
    (fence.is_open() && more.is_shut::<0>()).then_some(rest)
}

/// the first sixteen letters of a line
#[inline(always)]
fn front(line: &[u8]) -> u128 {
    match line.first_chunk() {
        Some(front) => u128::from_le_bytes(*front),
        None => last(line),
    }
}

/// the same of a shorter one, nothing stands behind its end
#[cold]
fn last(line: &[u8]) -> u128 {
    use o3::proof::range::Slice;
    Slice::<16>::prefix(line).word(0)
}

/// the name in front of a line
#[cold]
fn name(line: &[u8]) -> Result<&[u8], Fault> {
    use sark::head::Name;
    match scan::Class::<{ Name::TOKEN }, true>::cut(line) {
        (name @ [_, ..], [b':', ..]) => Ok(name),
        (_, []) => Err(Fault::More),
        _ if line == b"\r" => Err(Fault::More),
        _ => Err(Fault::Bad),
    }
}
