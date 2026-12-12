use std::num::NonZero;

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
}

impl State<'_> {
    pub(super) fn new() -> Self {
        Self {
            framing: Framing::Head,
            informational: 0,
        }
    }
}
