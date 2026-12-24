use crate::inbox::part;

/// what an inbox has taken out of the window
pub(super) enum Held {
    None,
    Part(part::Part),
    Whole(crate::Message<'static>),
}

impl Held {
    pub(super) const fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    pub(super) const fn size(&self) -> usize {
        match self {
            Self::Part(part) => part.size(),
            Self::None | Self::Whole(_) => 0,
        }
    }
}
