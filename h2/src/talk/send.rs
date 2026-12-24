use dope_manifold::io;
use o3::data::bytes;
use sark::reply;
use std::num;

/// an answer on its way: a head, a body, and the lines behind it
pub(crate) struct Send {
    rest: bytes::Rest<reply::Owed>,
    tail: Option<reply::Owed>,
    /// so much of what is left is its head
    head: usize,
    is_begun: bool,
    is_tail: bool,
}

impl Send {
    pub(crate) fn new(text: reply::Owed, head: usize, tail: Option<reply::Owed>) -> Self {
        Self {
            rest: text.into(),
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
        let head = tail.as_ref().len();
        Some(Self {
            is_tail: true,
            ..Self::new(tail, head, None)
        })
    }

    pub(crate) fn head<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        (out, seen): (&mut O, &io::Seen<'_, '_>),
        stream: num::NonZeroU32,
        encoder: &mut crate::Encoder,
    ) -> Result<(), io::Step> {
        use crate::frame::{
            flag::{LAST, WHOLE},
            kind::HEADERS,
        };
        use o3::data::bytes::write::Fixed;
        const HEAD: usize = crate::Frame::HEAD;
        if out.space().spare() < self.head {
            let _ = out.widen(seen);
        }
        let header = self.rest.as_ref().get(..self.head).ok_or(io::Step::Stuck)?;
        let mut space = out.space();
        if space.spare() < 16 {
            return Err(out.tide().full());
        }
        let most = space.spare().min(crate::Frame::MOST);
        let (kind, bits, start, update) = if self.is_begun {
            use crate::frame::kind::MORE;
            (MORE, 0, 0, None)
        } else if self.is_tail {
            encoder.open();
            (HEADERS, LAST, 0, encoder.update())
        } else if header.len() <= most {
            space.put(header).map_err(|_full| io::Step::Stuck)?;
            self.went(self.head);
            return Ok(());
        } else {
            let first = header.first_chunk::<HEAD>().ok_or(io::Step::Stuck)?;
            (HEADERS, first[4] & LAST, HEAD, None)
        };
        let told = update.map_or(&b""[..], Fixed::as_bytes);
        let block = header.get(start..).ok_or(io::Step::Stuck)?;
        let n = block.len().min(most - HEAD - told.len());
        let whole = u8::from(n == block.len()) * WHOLE;
        let size = (told.len() + n) as u32;
        let front = crate::Frame::head(kind, bits | whole, stream.get(), size);
        space
            .put(&front)
            .and_then(|()| space.put(told))
            .and_then(|()| space.put(&block[..n]))
            .map_err(|_full| io::Step::Stuck)?;
        if update.is_some() {
            encoder.sent();
        }
        self.is_begun = true;
        self.went(start + n);
        if self.is_ahead() {
            Err(io::Step::Room)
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
    pub(crate) fn data<'w, O: io::Out<'w, reply::Owed>>(
        &mut self,
        (out, seen): (&mut O, &io::Seen<'_, '_>),
        stream: num::NonZeroU32,
        most: usize,
    ) -> Result<(usize, bool), io::Step> {
        const HEAD: usize = crate::Frame::HEAD;
        let spare = out.space().spare();
        if spare < HEAD + most && spare < HEAD + self.rest.as_ref().len() {
            let _ = out.widen(seen);
        }
        let Ok((head, sent)) = out.frame(&mut self.rest, most) else {
            return Err(out.tide().full());
        };
        let is_done = self.is_done();
        *head = crate::Frame::data(stream.get(), sent, is_done && self.tail.is_none());
        Ok((sent, is_done))
    }
}
