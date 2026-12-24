mod ask;
mod body;
mod fault;
mod flow;
mod later;
mod queue;
mod site;
mod state;
mod whole;

pub(crate) use ask::Ask;
pub(crate) use body::Body;
pub(crate) use fault::Fault;
pub(crate) use flow::Flow;
pub(crate) use later::Later;
pub(crate) use queue::Queue;
pub(crate) use site::{Behind, Site, Went};
pub(crate) use state::{Gather, Run, Stage, State};
pub(crate) use whole::Whole;

use dope::timer;
use dope_manifold::keep;

/// where a stream stands between two turns
pub struct Talk<H>(pub(crate) Stage<H>);

/// what is kept for a stream: where it stands, and what its page needs
pub(crate) type Work<H, W> = (keep::Plain<Option<Talk<H>>>, W);

const _: () = assert!(size_of::<Option<Talk<[u64; 8]>>>() == 40);

impl<H> Talk<H> {
    /// a moment that is named is the page's own; a body on its way has no page yet, its moment is an end
    pub(crate) const fn new(state: State<H>, due: timer::Due) -> Self {
        let is_own = !due.is_none() && !matches!(state, State::Comes(_));
        Self(Stage::Open(state, is_own))
    }

    /// its peer is gone, the page goes on
    pub(crate) const fn left(left: sark::Gone) -> Self {
        Self(Stage::Open(State::Left(left), true))
    }

    /// what stays, and with it the share of its body
    pub(crate) fn hold(self, share: sark::Share) -> Self {
        match self.0 {
            Stage::Open(state, is_own) => {
                Self(Stage::Open(State::Holds(Box::new((state, share))), is_own))
            }
            stage => Self(stage),
        }
    }

    /// the share of its body, when nothing else of it stays
    pub(crate) fn share(self) -> Option<sark::Share> {
        match self.0 {
            Stage::Open(State::Holds(held), _) => Some(held.1),
            _ => None,
        }
    }

    /// until when its page goes on without a peer
    pub(crate) fn gone(&self) -> Option<sark::Gone> {
        let state = match &self.0 {
            Stage::Open(State::Holds(held), _) => &held.0,
            Stage::Open(state, _) => state,
            Stage::Skip(_) => return None,
        };
        match state {
            State::Left(left) => Some(*left),
            _ => None,
        }
    }
}
