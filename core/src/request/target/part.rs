/// a part of a path: its letters, or the number that they were read as
#[derive(Clone, Copy, Debug)]
pub enum Part<'a> {
    Text(&'a [u8]),
    Number(i64),
}

const _: () = assert!(size_of::<Part<'_>>() == size_of::<&[u8]>());

impl<'a> Part<'a> {
    pub const fn text(self) -> &'a [u8] {
        match self {
            Self::Text(text) => text,
            Self::Number(_) => b"",
        }
    }

    /// one part of a path, and what stands behind it from its `/` on
    #[inline(always)]
    pub fn split(text: &'a [u8]) -> (&'a [u8], &'a [u8]) {
        Self::cut(text, b'/')
    }

    /// the number that stands at `from` in the code of a path, and what is left behind its `?`
    pub(crate) fn coded(code: &[u8], from: usize) -> Option<(i64, usize)> {
        use crate::{pack::Coded, request::pairs::bits::Bits};
        let coded = Coded::new(code);
        let left = coded.end().checked_sub(from)?;
        if left <= u64::BITS as usize {
            Bits::<false>::part(coded, left)
        } else {
            Bits::<true>::part(coded, left)
        }
    }

    pub(in crate::request) fn cut(text: &'a [u8], byte: u8) -> (&'a [u8], &'a [u8]) {
        use o3::data::bytes::scan::Hit;
        Hit::find(text, &[byte]).map_or((text, b""), Hit::sides)
    }
}
