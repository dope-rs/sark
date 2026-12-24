/// why no answer comes, or no more of it
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cut {
    /// the peer says that nothing of the request had an effect
    Never(crate::Code),
    /// the peer gave it up, and it may have had one
    Reset(crate::Code),
    /// the answer is longer than its asker takes
    Long,
    /// what came is no answer
    Wrong(sark::Refusal),
}

impl Cut {
    /// what the peer hears of an answer that nobody takes
    pub(super) const fn code(self) -> crate::Code {
        match self {
            Self::Wrong(_) => crate::Code::Protocol,
            Self::Never(_) | Self::Reset(_) | Self::Long => crate::Code::Cancel,
        }
    }
}
