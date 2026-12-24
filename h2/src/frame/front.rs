use crate::frame::{self, flag};
use dope_manifold::io;
use std::num;

/// the nine bytes in front of a frame that a peer sends
#[derive(Clone, Copy)]
pub(crate) struct Front {
    word: u64,
    pub(crate) stream: Option<num::NonZeroU32>,
}

impl Front {
    #[inline(always)]
    fn nine(bytes: &[u8]) -> Option<Self> {
        use crate::frame::MASK;
        let nine = bytes.first_chunk::<{ crate::Frame::HEAD }>()?;
        let stream = u32::from_be_bytes(*nine.last_chunk()?) & MASK;
        Some(Self {
            word: u64::from_be_bytes(*nine.first_chunk()?),
            stream: num::NonZeroU32::new(stream),
        })
    }

    /// none until its nine bytes are here, and never one of a frame that is too long
    #[inline(always)]
    pub(crate) fn read(bytes: &[u8]) -> Result<Option<Self>, crate::Fault> {
        use crate::frame::MAX;
        match Self::nine(bytes) {
            Some(front) if front.size() > MAX => Err(crate::Fault::SIZE),
            front => Ok(front),
        }
    }

    /// the next piece of the head that this stream has begun
    pub(crate) fn more(
        bytes: &[u8],
        stream: num::NonZeroU32,
    ) -> Result<Option<Self>, crate::Fault> {
        use crate::frame::kind::MORE;
        match Self::nine(bytes) {
            Some(front) if front.kind() != MORE || front.stream != Some(stream) => {
                Err(crate::Fault::BAD)
            }
            _ => Self::read(bytes),
        }
    }

    pub(crate) const fn size(self) -> usize {
        (self.word >> 40) as usize
    }

    pub(crate) const fn kind(self) -> u8 {
        (self.word >> 32) as u8
    }

    const fn bits(self) -> u8 {
        (self.word >> 24) as u8
    }

    /// whether the head ends with it
    pub(crate) const fn is_whole(self) -> bool {
        use crate::frame::flag::WHOLE;
        self.bits() & WHOLE != 0
    }

    /// whether the peer's side of the stream ends with it
    pub(crate) const fn is_last(self) -> bool {
        self.bits() & flag::LAST != 0
    }

    /// how long this is, if it is all that comes of the body of that stream
    pub(crate) fn ends(self, stream: num::NonZeroU32) -> Option<usize> {
        use crate::frame::kind::DATA;
        let is_last = (self.kind(), self.bits()) == (DATA, flag::LAST);
        (is_last && self.stream == Some(stream)).then_some(self.size())
    }

    /// what stands behind it, once all of that is here
    #[inline(always)]
    pub(crate) fn body<'a>(self, input: &mut io::Input<'a>) -> Option<&'a [u8]> {
        let bytes: &'a [u8] = input.take(crate::Frame::HEAD + self.size())?;
        bytes.get(crate::Frame::HEAD..)
    }

    /// what it says of the connection or of a stream
    pub(crate) fn control<'a>(
        self,
        input: &mut io::Input<'a>,
    ) -> Result<Option<frame::Control<'a>>, crate::Fault> {
        let Some(body) = self.body(input) else {
            return Ok(None);
        };
        frame::Control::read((self.kind(), self.bits()), self.stream, body).map(Some)
    }

    /// a part of a body
    #[inline(always)]
    pub(crate) fn data<'a>(
        self,
        input: &mut io::Input<'a>,
    ) -> Result<Option<frame::Data<'a>>, crate::Fault> {
        let Some(mut body) = self.body(input) else {
            return Ok(None);
        };
        if self.bits() & flag::PADDED != 0 {
            body = self.text(flag::PADDED, body)?;
        }
        Ok(Some(frame::Data {
            body,
            size: self.size() as u32,
            is_last: self.is_last(),
        }))
    }

    /// the lines of a head, or the first of them
    #[inline(always)]
    pub(crate) fn block<'a>(
        self,
        input: &mut io::Input<'a>,
    ) -> Result<Option<&'a [u8]>, crate::Fault> {
        let Some(mut block) = self.body(input) else {
            return Ok(None);
        };
        const BOTH: u8 = flag::PADDED | flag::WEIGHED;
        if self.bits() & BOTH != 0 {
            block = self.text(BOTH, block)?;
        }
        Ok(Some(block))
    }

    /// what lies between its weight and its padding, `most` says which of them its kind may have
    fn text(self, most: u8, mut text: &[u8]) -> Result<&[u8], crate::Fault> {
        let stream = self.stream.ok_or(crate::Fault::BAD)?;
        let bits = self.bits() & most;
        let mut pad = 0;
        if bits & flag::PADDED != 0 {
            let (size, rest) = text.split_first().ok_or(crate::Fault::SIZE)?;
            (pad, text) = (usize::from(*size), rest);
        }
        if bits & flag::WEIGHED != 0 {
            use crate::frame::is_self;
            let (weight, rest) = text.split_first_chunk().ok_or(crate::Fault::SIZE)?;
            if is_self(stream, weight) {
                return Err(crate::Fault::BAD);
            }
            text = rest;
        }
        let size = text.len().checked_sub(pad).ok_or(crate::Fault::BAD)?;
        Ok(&text[..size])
    }
}
