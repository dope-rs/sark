use std::num;

/// the most frames into which one head may be cut
const PIECES: u32 = 64;

/// a head that comes in pieces: until the last is here nothing else may come (RFC 9113, 6.10)
pub(crate) struct Begun {
    pub(crate) stream: num::NonZeroU32,
    pub(crate) is_last: bool,
    count: u32,
    pub(crate) text: Vec<u8>,
}

impl Begun {
    pub(crate) fn new(stream: num::NonZeroU32, is_last: bool, first: &[u8]) -> Self {
        Self {
            stream,
            is_last,
            count: 0,
            text: first.to_vec(),
        }
    }

    /// one piece more may follow, of this size
    pub(crate) fn fits(&self, size: usize) -> Result<(), crate::Fault> {
        use crate::hpack::MOST;
        if self.count == PIECES || self.text.len() + size > MOST {
            use crate::Code;
            return Err(crate::Fault::end(Code::Calm));
        }
        Ok(())
    }

    pub(crate) fn push(&mut self, piece: &[u8]) {
        self.count += 1;
        self.text.extend_from_slice(piece);
    }
}
