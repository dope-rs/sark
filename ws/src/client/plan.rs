use std::{cell, num};

use dope::manifold::network::conn::egress::metadata::batch;
use dope::manifold::network::conn::egress::{self, credit};
use dope::net::link::egress::{Entries, Resident};
use dope::runtime::random;
use dope::runtime::random::Entropy;
use o3::buffer::storage;

use crate::{
    client::{self, channel},
    frame,
};

pub(super) const MAX_FRAME_OVERHEAD: usize = 14;

#[derive(Default)]
pub(super) struct Sequence {
    stream: cell::Cell<Option<Stream>>,
}

const MASK_DOMAIN: random::Domain = random::Namespace::new(*b"sark\0ws\0").fixed();
const MASK_LANE: u64 = u64::from_be_bytes(*b"mask key");

struct Tag;

impl random::Purpose for Tag {
    const DOMAIN: random::Domain = MASK_DOMAIN;
}

/// One OS-seeded keyed stream issuing a fresh masking key per frame. The
/// process secret is never derived from the wire, so consecutive keys stay
/// unpredictable to the peer.
struct Stream {
    root: random::Process<Tag>,
    cursor: u64,
}

impl Stream {
    fn try_new() -> Result<Self, client::Error> {
        Ok(Self {
            root: random::Process::<Tag>::random().map_err(client::Error::Entropy)?,
            cursor: 0,
        })
    }

    fn advance(&mut self) -> [u8; 4] {
        let cursor = self.cursor;
        self.cursor = cursor.wrapping_add(1);
        let [first, second, third, fourth, ..] = self.root.word::<MASK_LANE>(cursor).into_bytes();
        [first, second, third, fourth]
    }
}

#[derive(Clone, Copy)]
pub(super) struct Plan<'a> {
    frames: frame::Frames<'a>,
    batch: batch::Plan,
}

impl<'a> Plan<'a> {
    pub(super) fn new(
        opcode: u8,
        data: &'a [u8],
        chunk: num::NonZero<usize>,
    ) -> Result<Self, client::Error> {
        let (frames, count, wire, tail) = frame::Frames::plan(opcode, data, chunk)?;
        let full = count.get() - 1;
        let bytes = wire
            .checked_mul(full)
            .and_then(|bytes| bytes.checked_add(tail))
            .ok_or(client::Error::Resident {
                entries: full,
                frame: wire,
                tail,
            })?;
        Ok(Self {
            frames,
            batch: batch::Plan::new(
                Entries::new(u32::try_from(count.get()).map_err(|cause| {
                    client::Error::Entries {
                        actual: count.get(),
                        cause,
                    }
                })?),
                Resident::try_from(bytes).map_err(client::Error::Retention)?,
            )?,
        })
    }

    pub(super) fn one(opcode: u8, data: &'a [u8]) -> Result<Self, client::Error> {
        Self::new(opcode, data, num::NonZero::<usize>::MAX)
    }

    pub(super) const fn batch(self) -> batch::Plan {
        self.batch
    }

    pub(super) fn is_close(self) -> bool {
        self.frames.opcode() == 0x8
    }

    pub(super) fn admits(self, state: channel::Connection) -> Result<(), client::Error> {
        if state == channel::Connection::Closing && self.frames.opcode() <= 0x8 {
            Err(client::Error::Closing)
        } else {
            Ok(())
        }
    }

    pub(super) fn encode<'d, M: credit::Access<'d>>(
        self,
        masks: &Sequence,
        draft: &mut batch::Draft<'_, '_, 'd, storage::Shared, M>,
    ) -> Result<(), client::Error> {
        let mut stream = match masks.stream.take() {
            Some(stream) => stream,
            None => Stream::try_new()?,
        };
        let result = 'frames: {
            for frame in self.frames {
                let mask = stream.advance();
                let frame = match frame.bind(mask).try_owned() {
                    Ok(frame) => frame,
                    Err(error) => break 'frames Err(client::Error::Build(error)),
                };
                let frame = match egress::NonEmpty::try_new(frame) {
                    Ok(frame) => frame,
                    Err(rejected) => {
                        let (frame, error) = rejected.into_parts();
                        drop(frame);
                        break 'frames Err(client::Error::Load(error));
                    }
                };
                if let Err(error) = draft.try_push(frame) {
                    break 'frames Err(client::Error::Rejected(error));
                }
            }
            Ok(())
        };
        masks.stream.set(Some(stream));
        result
    }
}
