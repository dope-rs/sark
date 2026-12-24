use std::num;

mod control;
pub(crate) mod flag;
mod front;
pub(crate) mod kind;

pub(crate) use control::Control;
pub(crate) use front::Front;

const MASK: u32 = 0x7fff_ffff;
const MAX: usize = crate::Settings::INITIAL.frame as usize;

/// a part of a body
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Data<'a> {
    pub(crate) body: &'a [u8],
    /// what it takes of the window: its padding is counted too
    pub(crate) size: u32,
    pub(crate) is_last: bool,
}

/// is it itself that a stream hangs on, by the five bytes of its weight: RFC 7540 5.3.1
fn is_self(stream: num::NonZeroU32, [on @ .., _]: &[u8; 5]) -> bool {
    u32::from_be_bytes(*on) & MASK == stream.get()
}

/// the frames that we write
pub(crate) struct Frame;

impl Frame {
    /// the bytes in front of each
    pub(crate) const HEAD: usize = 9;
    /// the longest frame that is read
    pub(crate) const MOST: usize = Self::HEAD + MAX;

    #[inline(always)]
    pub(crate) const fn head(kind: u8, bits: u8, stream: u32, size: u32) -> [u8; Self::HEAD] {
        let (stream, size) = ((stream & MASK) as u64, size as u64);
        let word = size << 40 | (kind as u64) << 32 | (bits as u64) << 24 | stream >> 8;
        let mut head = [stream as u8; Self::HEAD];
        if let Some(front) = head.first_chunk_mut() {
            *front = word.to_be_bytes();
        }
        head
    }

    /// in front of a part of a body
    pub(crate) const fn data(stream: u32, size: usize, is_last: bool) -> [u8; Self::HEAD] {
        use crate::frame::kind::DATA;
        let bits = if is_last { flag::LAST } else { 0 };
        Self::head(DATA, bits, stream, size as u32)
    }

    /// in front of a block of lines that is whole
    pub(crate) const fn lines(stream: u32, size: usize, is_last: bool) -> [u8; Self::HEAD] {
        use crate::frame::{flag::WHOLE, kind::HEADERS};
        let last = if is_last { flag::LAST } else { 0 };
        Self::head(HEADERS, WHOLE | last, stream, size as u32)
    }

    pub(crate) fn reset(stream: num::NonZeroU32, code: crate::Code) -> [u8; Self::HEAD + 4] {
        use crate::frame::kind::RESET;
        let mut out = [0; Self::HEAD + 4];
        let (head, body) = out.split_at_mut(Self::HEAD);
        head.copy_from_slice(&Self::head(RESET, 0, stream.get(), 4));
        body.copy_from_slice(&(code as u32).to_be_bytes());
        out
    }

    pub(crate) fn goaway(last: u32, code: crate::Code) -> [u8; Self::HEAD + 8] {
        use crate::frame::kind::GOAWAY;
        let mut out = [0; Self::HEAD + 8];
        let (head, body) = out.split_at_mut(Self::HEAD);
        head.copy_from_slice(&Self::head(GOAWAY, 0, 0, 8));
        body[..4].copy_from_slice(&(last & MASK).to_be_bytes());
        body[4..].copy_from_slice(&(code as u32).to_be_bytes());
        out
    }

    pub(crate) const fn window(
        stream: Option<num::NonZeroU32>,
        more: num::NonZeroU32,
    ) -> [u8; Self::HEAD + 4] {
        use crate::frame::kind::WINDOW;
        let mut out = [0; Self::HEAD + 4];
        let id = match stream {
            Some(stream) => stream.get(),
            None => 0,
        };
        let (head, body) = out.split_at_mut(Self::HEAD);
        head.copy_from_slice(&Self::head(WINDOW, 0, id, 4));
        body.copy_from_slice(&more.get().to_be_bytes());
        out
    }

    pub(crate) fn pong(data: [u8; 8]) -> [u8; Self::HEAD + 8] {
        use crate::frame::kind::PING;
        let mut out = [0; Self::HEAD + 8];
        let (head, body) = out.split_at_mut(Self::HEAD);
        head.copy_from_slice(&Self::head(PING, flag::ACK, 0, 8));
        body.copy_from_slice(&data);
        out
    }

    pub(crate) const fn ack() -> [u8; Self::HEAD] {
        use crate::frame::kind::SETTINGS;
        Self::head(SETTINGS, flag::ACK, 0, 0)
    }
}
