use std::mem;

use dope_quic::wire::varint::VarInt;
use o3::{buffer::storage::inline, depot::queue::ring};
use sark_core::manifold::stream::Boundary;

use crate::{conn::output, frame, stream};

pub(in crate::conn) struct Entry<'d> {
    boundary: Boundary,
    pub(in crate::conn::io) content: output::Content<'d>,
}

pub(crate) trait Stage<'d>: Sized {
    const MAY_CHARGE: bool = true;
    const REJECT_OVERSIZED: bool = false;

    fn charge(&self) -> output::WriteCharge;
    fn into_write(self, target: stream::Identity) -> output::Write<'d>;
}

impl<'d> Entry<'d> {
    pub(in crate::conn::io) fn head(
        content: output::Content<'d>,
        trailing: Option<&Self>,
        end: Boundary,
    ) -> Self {
        Self::new(
            content,
            if trailing.is_some() {
                Boundary::More
            } else {
                end
            },
        )
    }

    pub(in crate::conn) fn single(prefix: frame::Prefix, boundary: Boundary) -> Self {
        Self::new(
            output::Content::Wire {
                prefix,
                payload: None,
            },
            boundary,
        )
    }

    pub(in crate::conn::io) fn new(content: output::Content<'d>, boundary: Boundary) -> Self {
        Self { content, boundary }
    }
}

pub(in crate::conn) struct Fin;

impl<'d> Stage<'d> for Fin {
    const MAY_CHARGE: bool = false;

    fn charge(&self) -> output::WriteCharge {
        output::WriteCharge::default()
    }

    fn into_write(self, target: stream::Identity) -> output::Write<'d> {
        output::Write::single(
            target,
            frame::Prefix::Inline(inline::Bytes::new()),
            Boundary::End,
        )
    }
}

impl<'d> Stage<'d> for Entry<'d> {
    fn charge(&self) -> output::WriteCharge {
        self.content.charge()
    }

    fn into_write(self, target: stream::Identity) -> output::Write<'d> {
        output::Write::new(target, self.content, self.boundary)
    }
}

impl<'d> Stage<'d> for &mut Entry<'d> {
    fn charge(&self) -> output::WriteCharge {
        self.content.charge()
    }

    fn into_write(self, target: stream::Identity) -> output::Write<'d> {
        let empty = output::Content::Data {
            length: VarInt::from_u8(0),
            payload: None,
        };
        let content = mem::replace(&mut self.content, empty);
        output::Write::new(target, content, self.boundary)
    }
}

impl<'d> Stage<'d> for frame::Prefix {
    fn charge(&self) -> output::WriteCharge {
        let resident = match self {
            Self::Inline(_) => 0,
            Self::Owned(bytes) => bytes.capacity(),
        };
        output::WriteCharge::new(self.len(), resident)
    }

    fn into_write(self, target: stream::Identity) -> output::Write<'d> {
        output::Write::single(target, self, Boundary::More)
    }
}

impl<'d> Stage<'d> for ring::raw::Front<'_, (frame::Prefix, u64)> {
    fn charge(&self) -> output::WriteCharge {
        self.get().0.charge()
    }

    fn into_write(self, target: stream::Identity) -> output::Write<'d> {
        output::Write::single(target, self.remove().0, Boundary::More)
    }
}
