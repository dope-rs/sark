use crate::inbox::part;
use dope_manifold::conn;

/// what an inbox has taken out of the window
pub(super) enum Held {
    None,
    Part(part::Part),
    Whole(crate::Message<'static>, Option<conn::Loan>),
    /// its reader has the message, and may wait with it: it is owed until he asks for the next
    Given {
        _loan: conn::Loan,
    },
}

impl Held {
    pub(super) const fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    pub(super) fn size(&self) -> usize {
        match self {
            Self::Part(part) => part.size(),
            Self::None | Self::Whole(..) | Self::Given { .. } => 0,
        }
    }
}
