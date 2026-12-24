use dope_manifold::io;

type More = (Option<[u8; 2]>, Option<[u8; 8]>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Kind {
    More,
    Text,
    Binary,
    Close = 8,
    Ping,
    Pong,
}

impl Kind {
    /// by the first byte of a frame, and whether it is the last of its message, as a control frame always is
    pub(super) const fn read(first: u8) -> Option<(Self, bool)> {
        Some(match first {
            0 => (Self::More, false),
            1 => (Self::Text, false),
            2 => (Self::Binary, false),
            0x80 => (Self::More, true),
            0x81 => (Self::Text, true),
            0x82 => (Self::Binary, true),
            0x88 => (Self::Close, true),
            0x89 => (Self::Ping, true),
            0x8a => (Self::Pong, true),
            _ => return None,
        })
    }

    pub(crate) const fn is_control(self) -> bool {
        self as u8 & 8 != 0
    }

    pub(crate) const fn is_asking(self) -> bool {
        matches!(self, Self::Ping | Self::Close)
    }

    #[inline(always)]
    pub const fn head(self, size: usize) -> ([u8; 2], More) {
        use crate::frame::SHORT;
        let (short, word, long) = if size <= SHORT as usize {
            (size as u8, None, None)
        } else if size <= u16::MAX as usize {
            use crate::frame::WORD;
            (WORD, Some((size as u16).to_be_bytes()), None)
        } else {
            use crate::frame::LONG;
            (LONG, None, Some((size as u64).to_be_bytes()))
        };
        ([128 | self as u8, short], (word, long))
    }

    /// a whole frame without a key
    pub fn write<B>(self, space: &mut io::Space<'_, B>, body: &[u8]) -> Result<(), io::Stall<B>> {
        let (_, place) = self.cut(space, &[], body.len())?;
        place.copy_from_slice(body);
        Ok(())
    }

    pub(crate) fn cut<'a, B>(
        self,
        space: &'a mut io::Space<'_, B>,
        key: &[u8],
        size: usize,
    ) -> Result<(&'a mut [u8], &'a mut [u8]), io::Stall<B>> {
        let (first, (word, long)) = self.head(size);
        let word = word.as_slice().as_flattened();
        let long = long.as_slice().as_flattened();
        let count = first.len() + word.len() + long.len() + key.len();
        let (head, place) = space.cut(count + size)?.split_at_mut(count);
        let lines = first.iter().chain(word).chain(long).chain(key);
        for (byte, place) in lines.zip(&mut *head) {
            *place = *byte;
        }
        Ok((head, place))
    }
}
