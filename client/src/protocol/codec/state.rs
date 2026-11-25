use std::num::NonZero;

use o3::buffer::resident;

use super::chunks::Chunks;

#[derive(Clone, Copy)]
pub(super) enum Content {
    Allowed,
    Forbidden,
}

pub(super) enum Framing<'d> {
    Head,
    Sized {
        remaining: NonZero<usize>,
    },
    Chunked(Chunks<'d>),
    UntilEof {
        received: usize,
        content: Content,
    },
    Failed,
}

pub struct State<'d> {
    pub(super) framing: Framing<'d>,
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
