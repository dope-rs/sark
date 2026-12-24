use crate::hpack;
use dope_manifold::{conn, io};
use std::num;

/// the most frames into which one head may be cut
const PIECES: u32 = 64;

/// a head that comes in pieces: until the last is here nothing else may come (RFC 9113, 6.10)
pub(crate) struct Begun {
    pub(crate) stream: num::NonZeroU32,
    pub(crate) is_last: bool,
    count: u32,
    text: conn::Kept,
}

impl Begun {
    pub(crate) fn new(stream: num::NonZeroU32, is_last: bool) -> Self {
        Self {
            stream,
            is_last,
            count: 0,
            text: conn::Kept::new().until(hpack::MOST),
        }
    }

    pub(crate) fn text(&self) -> &[u8] {
        self.text.as_ref()
    }

    /// one piece more may follow, of this size
    pub(crate) fn fits(&self, size: usize) -> Result<(), crate::Fault> {
        if self.count > PIECES || self.text.len() + size > hpack::MOST {
            use crate::Code;
            return Err(crate::Fault::end(Code::Calm));
        }
        Ok(())
    }

    pub(crate) fn push<'w>(
        &mut self,
        (seen, input): (&io::Seen<'_, '_>, &io::Input<'w>),
        piece: &'w [u8],
    ) {
        self.count += 1;
        self.text.push(seen, input, piece);
    }
}
