use crate::field::metadata::block;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome<C> {
    Initial(C),
    Other,
    Rejected(block::Validation),
}

impl<C> Outcome<C> {
    pub const fn validation(&self) -> block::Validation {
        match self {
            Self::Initial(_) | Self::Other => block::Validation::Valid,
            Self::Rejected(check) => *check,
        }
    }

    pub fn into_parts(self) -> (Option<C>, block::Validation) {
        match self {
            Self::Initial(control) => (Some(control), block::Validation::Valid),
            Self::Other => (None, block::Validation::Valid),
            Self::Rejected(check) => (None, check),
        }
    }
}
