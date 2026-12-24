use crate::line;
use std::num;

/// the streams that have a row, and which of them there were
pub(crate) struct Roll {
    rows: crate::Line<u8>,
    /// answered at their head, before their request has ended
    pub(crate) half: crate::Line<crate::Cap>,
    /// the newest that the peer has opened
    pub(crate) last: u32,
    cut: u32,
    most: usize,
}

impl Default for Roll {
    fn default() -> Self {
        use crate::STREAMS;
        Self {
            rows: crate::Line::default(),
            half: crate::Line::default(),
            last: 0,
            cut: 0,
            most: STREAMS,
        }
    }
}

impl Roll {
    pub(crate) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// a stream may open if it is new and there is a place for it beside those that wait
    #[inline(always)]
    pub(crate) fn fresh(&self, stream: num::NonZeroU32, waits: usize) -> Option<line::Fresh> {
        if self.rows.len() + waits < self.most {
            line::Fresh::new(stream, self.last)
        } else {
            None
        }
    }

    pub(crate) const fn shut(&mut self) {
        self.most = 0;
    }

    pub(crate) fn find(&self, stream: num::NonZeroU32) -> Result<Option<u8>, crate::Fault> {
        if stream.get() > self.last || stream.get() & 1 == 0 {
            return Err(crate::Fault::BAD);
        }
        Ok(self.rows.find(stream).map(|found| *found.1))
    }

    pub(crate) fn places(&self) -> impl Iterator<Item = u8> {
        self.rows.iter().map(|row| row.1)
    }

    pub(crate) fn enter(&mut self, stream: num::NonZeroU32, at: u8) {
        self.rows.enter(stream, at);
    }

    pub(crate) fn leave(&mut self, stream: num::NonZeroU32) -> Option<u8> {
        self.rows.remove(stream)
    }

    pub(crate) fn hide(&mut self, stream: num::NonZeroU32) -> num::NonZeroU32 {
        self.rows.hide(stream)
    }

    /// a part of a body that nobody reads: its peer may end the stream, else it hears that
    pub(crate) fn part(&mut self, stream: num::NonZeroU32, is_last: bool) -> crate::Went {
        use crate::Code;
        if self.half.find(stream).is_none() {
            return if self.is_cut(stream) {
                crate::Went::Done
            } else {
                crate::Went::Cut(Code::Closed)
            };
        }
        if is_last {
            self.half.remove(stream);
            return crate::Went::Done;
        }
        crate::Went::Cut(Code::Done)
    }

    pub(crate) fn cut(&mut self, stream: num::NonZeroU32) {
        self.half.remove(stream);
        self.cut = self.cut.max(stream.get());
    }

    /// may the peer still speak on it without having heard that it is over
    pub(crate) fn is_cut(&self, stream: num::NonZeroU32) -> bool {
        stream.get() <= self.cut && self.half.find(stream).is_none()
    }
}
