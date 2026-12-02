mod sink;
pub(in crate::field::metadata) use sink::Sink;

use crate::field::metadata::{
    block, section,
    section::{state, storage},
};
use state::{RetainedHead, Selected};

pub enum Indexed<R> {
    Skip,
    Buffered(R),
}

pub type Head<P, C = block::Plan> = RetainedHead<<P as section::Policy>::Block, Selected<P>, C>;

pub enum Final<P: section::Policy, C = block::Plan> {
    Initial(Head<P, C>, block::Framing),
    /// Admitted trailers or a push promise, without a request routing plan.
    Other(Head<P, ()>, block::Framing),
    Rejected(Rejected<P>),
}

pub struct Rejected<P: section::Policy> {
    _head: Head<P, ()>,
    sealed: block::Validation,
    finished: block::Validation,
}

impl<P: section::Policy> Rejected<P> {
    pub fn validation(&self) -> (block::Validation, block::Validation) {
        (self.sealed, self.finished)
    }
}

impl<P: section::Policy, C> Final<P, C> {
    pub(super) fn new(
        storage: storage::Finished<P::Block>,
        pick: P::Selection,
        sealed: block::Validation,
        outcome: block::Outcome<C>,
        framing: block::Framing,
    ) -> Self {
        let head = RetainedHead {
            fields: <P::Block as storage::Block>::from(storage),
            pick: Selected { value: pick },
            control: (),
        };
        match (sealed, outcome) {
            (block::Validation::Valid, block::Outcome::Initial(control)) => {
                Self::Initial(head.bind(control), framing)
            }
            (block::Validation::Valid, block::Outcome::Other) => Self::Other(head, framing),
            (sealed, outcome) => Self::Rejected(Rejected {
                _head: head,
                sealed,
                finished: outcome.validation(),
            }),
        }
    }

    pub fn framing(&self) -> Option<block::Framing> {
        match self {
            Self::Initial(_, framing) | Self::Other(_, framing) => Some(*framing),
            Self::Rejected(_) => None,
        }
    }
}
