use dope_manifold::io;
use o3::data::bytes;
use sark::reply;
use std::num;

/// an answer on its way: a head, a body, and the lines behind it
pub(crate) struct Send {
    rest: bytes::Rest<reply::Load>,
    tail: Option<Vec<u8>>,
    /// so much of what is left is its head
    head: usize,
    is_begun: bool,
    is_tail: bool,
}

impl Send {
    pub(crate) fn new(load: reply::Load, head: usize, tail: Option<Vec<u8>>) -> Self {
        Self {
            rest: load.into(),
            tail,
            head,
            is_begun: false,
            is_tail: false,
        }
    }

    pub(crate) const fn is_ahead(&self) -> bool {
        self.head != 0
    }

    pub(crate) fn is_done(&self) -> bool {
        self.rest.as_ref().is_empty()
    }

    pub(crate) fn tail(&mut self) -> Option<Self> {
        let tail = self.tail.take()?;
        let head = tail.len();
        Some(Self {
            is_tail: true,
            ..Self::new(tail.into(), head, None)
        })
    }

    pub(crate) fn head<'d, I: io::Io<'d, Peer = ()>>(
        &mut self,
        wire: &mut I,
        stream: num::NonZeroU32,
        encoder: &mut crate::Encoder,
    ) -> Result<(), io::Stall<I::Brand>> {
        use crate::frame::{
            flag::{LAST, WHOLE},
            kind::HEADERS,
        };
        use dope_manifold::io::Why;
        use o3::data::bytes::write::Fixed;
        const HEAD: usize = crate::Frame::HEAD;
        let never = || io::Stall::new(Why::Never);
        let header = self.rest.as_ref().get(..self.head).ok_or_else(never)?;
        let mut space = wire.space();
        space.fits(16)?;
        let most = space.left().min(crate::Frame::MOST);
        let (kind, bits, start, update) = if self.is_begun {
            use crate::frame::kind::MORE;
            (MORE, 0, 0, None)
        } else if self.is_tail {
            (HEADERS, LAST, 0, encoder.update())
        } else if header.len() <= most {
            space.put(header)?;
            self.went(self.head);
            return Ok(());
        } else {
            let first = header.first_chunk::<HEAD>().ok_or_else(never)?;
            (HEADERS, first[4] & LAST, HEAD, None)
        };
        let told = update.map_or(&b""[..], Fixed::as_bytes);
        let block = header.get(start..).ok_or_else(never)?;
        let n = block.len().min(most - HEAD - told.len());
        let whole = u8::from(n == block.len()) * WHOLE;
        let size = (told.len() + n) as u32;
        space.put(&crate::Frame::head(kind, bits | whole, stream.get(), size))?;
        space.put(told)?;
        space.put(&block[..n])?;
        if update.is_some() {
            encoder.sent();
        }
        self.is_begun = true;
        self.went(start + n);
        if self.is_ahead() {
            Err(io::Stall::new(Why::Room))
        } else {
            Ok(())
        }
    }

    /// the next `count` letters of the head are out
    const fn went(&mut self, count: usize) {
        self.rest.take(count);
        self.head -= count;
    }

    /// one frame of its body, how much that was and whether it was the last
    pub(crate) fn data<'d, I: io::Io<'d, Peer = (), Load = reply::Load>>(
        &mut self,
        wire: &mut I,
        stream: num::NonZeroU32,
        most: usize,
    ) -> Result<(usize, bool), io::Stall<I::Brand>> {
        let (head, sent) = wire.frame((), &mut self.rest, most)?;
        let is_done = self.is_done();
        *head = crate::Frame::data(stream.get(), sent, is_done && self.tail.is_none());
        Ok((sent, is_done))
    }
}
