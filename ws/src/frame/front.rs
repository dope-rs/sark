use crate::{
    frame::{self, sealed},
    role,
};
use std::marker;

/// what stands in front of a window: which frame, how long, and where its body begins
pub struct Front<R> {
    pub kind: frame::Kind,
    pub(crate) is_last: bool,
    /// bytes of its head
    pub(crate) skip: u8,
    /// bytes of its body
    pub(crate) size: u64,
    role: marker::PhantomData<R>,
}

impl<R: role::Role> Front<R> {
    /// nothing as long as its size is not there; the key may still be on its way
    #[inline(always)]
    pub(crate) fn parse(window: &[u8]) -> Result<Option<Self>, crate::Close> {
        use crate::frame::{LONG, WORD};
        let [first, second, rest @ ..] = window else {
            return Ok(None);
        };
        let (mark, least) = if R::MASKED { (128, 6) } else { (0, 2) };
        let (kind, is_last) = frame::Kind::read(*first).ok_or(crate::Close::PROTOCOL)?;
        let (size, more) = match second ^ mark {
            size @ 0..=frame::SHORT => (size.into(), 0),
            WORD if !kind.is_control() => match rest.first_chunk() {
                Some(size) => (wide(u16::from_be_bytes(*size).into(), WORD.into())?, 2),
                None => return Ok(None),
            },
            LONG if !kind.is_control() => match rest.first_chunk() {
                Some(size) => (wide(u64::from_be_bytes(*size), 1 << 16)?, 8),
                None => return Ok(None),
            },
            _ => return Err(crate::Close::PROTOCOL),
        };
        Ok(Some(Self {
            kind,
            is_last,
            skip: least + more,
            size,
            role: marker::PhantomData,
        }))
    }

    /// a whole message in this one frame
    #[inline(always)]
    pub(crate) const fn is_message(&self) -> bool {
        self.is_last && matches!(self.kind, frame::Kind::Text | frame::Kind::Binary)
    }

    /// bytes of the frame
    #[inline(always)]
    pub const fn count(&self) -> usize {
        self.skip as usize + self.size as usize
    }

    pub(crate) fn mask(&self, head: &[u8]) -> frame::Mask {
        frame::Mask::new(if R::MASKED {
            head.last_chunk().copied().unwrap_or_default()
        } else {
            [0; 4]
        })
    }

    #[inline(always)]
    pub fn open<'a>(&self, bytes: &'a mut [u8]) -> &'a mut [u8] {
        if R::MASKED {
            self.bare(bytes).bytes()
        } else {
            bytes.get_mut(self.skip.into()..).unwrap_or_default()
        }
    }

    pub(crate) fn copy<'a>(
        &self,
        window: &[u8],
        place: &'a mut [u8; frame::SHORT as usize],
    ) -> &'a [u8] {
        let bytes = window.get(..self.count()).unwrap_or_default();
        let (head, body) = bytes.split_at(bytes.len().min(self.skip.into()));
        let count = body.len().min(place.len());
        self.mask(head).copy(&body[..count], &mut place[..count]);
        &place[..count]
    }

    #[inline(always)]
    fn bare<'a>(&self, bytes: &'a mut [u8]) -> sealed::Bare<'a> {
        sealed::Bare::strip(bytes, self.skip.into())
    }

    #[inline(always)]
    pub fn read(self, bytes: &mut [u8]) -> Result<crate::Message<'_>, crate::Close> {
        Ok(if self.kind != frame::Kind::Text {
            crate::Message::Binary((&*self.open(bytes)).into())
        } else if R::MASKED {
            crate::Message::Text(self.bare(bytes).text()?.into())
        } else {
            use o3::data::bytes::text::Str;
            crate::Message::Text(Str::new(&*self.open(bytes))?.text().into())
        })
    }
}

/// a size is said in as few bytes as it needs
fn wide(size: u64, least: u64) -> Result<u64, crate::Close> {
    if size < least || size > i64::MAX as u64 {
        Err(crate::Close::PROTOCOL)
    } else {
        Ok(size)
    }
}
