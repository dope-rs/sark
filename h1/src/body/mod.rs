pub(crate) mod chunk;
pub(crate) mod chunks;
mod coding;
mod size;

pub(crate) use coding::Coding;
pub(crate) use size::Size;

use dope_manifold::io;
use std::num;

/// what has not come of a body
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Body {
    None,
    Length(num::NonZeroU64),
    Chunked(crate::Chunks),
    Open,
}

impl Body {
    pub const fn sized(size: u64) -> Self {
        match num::NonZeroU64::new(size) {
            Some(size) => Self::Length(size),
            None => Self::None,
        }
    }

    pub const fn has_body(&self) -> bool {
        !matches!(self, Self::None)
    }

    /// the body and what follows it, if all of it stands here in one piece
    #[inline(always)]
    pub(crate) fn whole<'a>(&self, text: &'a [u8]) -> Option<(&'a [u8], &'a [u8])> {
        match self {
            Self::None => Some((&text[..0], text)),
            Self::Length(left) => text.split_at_checked(usize::try_from(left.get()).ok()?),
            Self::Chunked(chunks) => chunks.whole(text),
            Self::Open => None,
        }
    }

    /// the part that stands in front, and how many bytes were passed with it
    pub fn read<'a>(&mut self, window: &'a [u8]) -> Result<(&'a [u8], usize), sark::Refusal> {
        let part = match self {
            Self::None => &window[..0],
            Self::Length(left) => {
                let left = left.get();
                let count = left.min(window.len() as u64);
                *self = Self::sized(left - count);
                &window[..count as usize]
            }
            Self::Chunked(chunks) => {
                use crate::Chunk;
                let (chunk, used) = chunks.read(window)?;
                let part = match chunk {
                    Chunk::Data(part) => part,
                    Chunk::More => &window[..0],
                    Chunk::End => {
                        *self = Self::None;
                        &window[..0]
                    }
                };
                return Ok((part, used));
            }
            Self::Open => window,
        };
        Ok((part, part.len()))
    }

    /// joins all that has come of it where it lies, as far as it is right and not more than `most`
    pub(crate) fn join(
        &mut self,
        input: &mut io::Input<'_>,
        came: &mut io::Joined,
        most: u64,
    ) -> Result<(), sark::Refusal> {
        while self.has_body() {
            let mut left = *self;
            let (part, size) = left.read(&input.bytes()[came.end()..])?;
            let count = part.len();
            if (came.len() + count) as u64 > most {
                return Err(sark::Refusal::Large);
            }
            if size == 0 {
                break;
            }
            came.join(input, size - count..size, size);
            *self = left;
        }
        Ok(())
    }

    /// so many bytes of the part that was read last were not taken
    pub(crate) fn back(&mut self, count: u64) {
        match self {
            Self::None => *self = Self::sized(count),
            Self::Length(left) => *self = Self::sized(left.get() + count),
            Self::Chunked(chunks) => chunks.back(count),
            Self::Open => {}
        }
    }
}
