use dope::queue;

pub enum Stop {
    /// what is said back does not fit
    Full,
    Over(Option<crate::Close>),
    Fault(crate::Close),
}

impl From<queue::Full> for Stop {
    fn from(queue::Full: queue::Full) -> Self {
        Self::Full
    }
}

impl From<crate::Close> for Stop {
    fn from(code: crate::Close) -> Self {
        Self::Fault(code)
    }
}
