/// a text as it comes, in its letters or in their code
#[derive(Clone, Copy, Debug)]
pub enum Part<'a> {
    Plain(&'a [u8]),
    Coded(&'a [u8]),
}

impl<'a> Part<'a> {
    pub fn read(bits: u32, input: &'a [u8]) -> Option<(Self, &'a [u8])> {
        let (&first, rest) = input.split_first()?;
        Self::after(bits, first, rest)
    }

    /// whose first byte is taken off already
    pub fn after(bits: u32, first: u8, rest: &'a [u8]) -> Option<(Self, &'a [u8])> {
        use crate::pack::Integer;
        let coded = first & 1u8.checked_shl(bits)? != 0;
        let (size, rest) = Integer::after(bits, first, rest)?;
        let (bytes, rest) = rest.split_at_checked(size as usize)?;
        let part = if coded {
            Self::Coded(bytes)
        } else {
            Self::Plain(bytes)
        };
        Some((part, rest))
    }

    /// a short text in its code: the code, all from it on, and what follows it
    #[inline(always)]
    pub fn short(input: &'a [u8]) -> Option<[&'a [u8]; 3]> {
        let [size @ 128..=254, rest @ ..] = input else {
            return None;
        };
        let (code, tail) = rest.split_at_checked(usize::from(size & 127))?;
        Some([code, rest, tail])
    }
}
