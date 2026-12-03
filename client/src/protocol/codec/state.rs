use std::num::NonZero;

use o3::buffer::resident;

use crate::protocol::codec::chunks::Chunks;

#[derive(Clone, Copy)]
pub(crate) enum Content {
    Allowed,
    Forbidden,
}

pub(crate) enum Framing<'d> {
    Head,
    Sized { left: NonZero<usize> },
    Chunked(Chunks<'d>),
    UntilEof { received: usize, content: Content },
}

pub struct State<'d> {
    pub(crate) framing: Framing<'d>,
    pub(super) informational: usize,
    pub(super) budget: resident::Budget<'d>,
}

impl<'d> State<'d> {
    pub(super) fn new(budget: resident::Budget<'d>) -> Self {
        Self {
            framing: Framing::Head,
            informational: 0,
            budget,
        }
    }
}
