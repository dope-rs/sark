//! Allocation-free scheduling over carrier-owned stream records.

mod drive;
mod occupied;
mod policy;
mod records;
mod runtime;
mod vacant;

pub use drive::{Advance, Round};
use o3::depot::{array::Index, map::direct, queue::indexed::lanes};
pub use occupied::Occupied;
pub use records::Records;
pub use runtime::Runtime;
pub use vacant::Vacant;

use crate::manifold;

pub const LANES: usize = 7;
pub type Entry<'a, K, T, const N: usize = LANES> = lanes::entry::raw::Slot<'a, K, T, N, true>;
pub type Vacancy<'a, K, T, const N: usize = LANES> = lanes::entry::raw::Slot<'a, K, T, N, false>;

/// Physical resource that owns a blocked stream's next wakeup.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Wait {
    Connection,
    Stream,
    Egress,
}

/// Static classification of one carrier-native blocked result.
pub trait Block: Copy + Eq {
    fn wait(self) -> Wait;
}

/// A carrier wakeup delivered to its resident scheduling domain.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Wake<K> {
    Connection,
    Stream(K),
}

/// Whether owned work still prevents retirement.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Quiescence {
    Busy,
    Quiet,
}

const _: () = {
    assert!(core::mem::size_of::<Quiescence>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Quiescence>() == core::mem::align_of::<bool>());
};

/// Whether this turn released carrier egress capacity.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Egress {
    Unchanged,
    Released,
}

const _: () = {
    assert!(core::mem::size_of::<Egress>() == core::mem::size_of::<bool>());
    assert!(core::mem::align_of::<Egress>() == core::mem::align_of::<bool>());
};

/// Result of one bounded egress turn.
#[derive(Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Turn<B> {
    Complete,
    Progress,
    Blocked(B),
    Idle,
}

/// The statically selected kind of a stream quantum.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WorkClass {
    Control,
    Data,
}

impl WorkClass {
    pub const fn ready_lane<const N: usize>(self) -> Index<N> {
        match self {
            Self::Control => Index::<N>::at::<0>(),
            Self::Data => Index::<N>::at::<1>(),
        }
    }

    const fn blocked_lane<const N: usize>(self, blocked: Option<Wait>) -> Index<N> {
        match (blocked, self) {
            (None, class) => class.ready_lane(),
            (Some(Wait::Egress), Self::Control) => Index::<N>::at::<4>(),
            (Some(Wait::Egress), Self::Data) => Index::<N>::at::<1>(),
            (Some(Wait::Connection), Self::Control) => Index::<N>::at::<5>(),
            (Some(Wait::Connection), Self::Data) => Index::<N>::at::<2>(),
            (Some(Wait::Stream), Self::Control) => Index::<N>::at::<6>(),
            (Some(Wait::Stream), Self::Data) => Index::<N>::at::<3>(),
        }
    }
}

/// One control quantum and its complete scheduling continuation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ControlTurn<B> {
    step: Step<B>,
    activity: WorkClass,
}

impl<B> ControlTurn<B> {
    pub const fn from_step(step: DataTurn<B>, activity: WorkClass) -> Self {
        Self { step, activity }
    }

    pub const fn progress(next: WorkClass) -> Self {
        Self {
            step: Step::Progress(next),
            activity: WorkClass::Control,
        }
    }

    pub const fn blocked(block: B) -> Self {
        Self {
            step: Step::Blocked(block),
            activity: WorkClass::Control,
        }
    }

    pub const fn complete() -> Self {
        Self {
            step: Step::Complete,
            activity: WorkClass::Control,
        }
    }

    pub const fn idle() -> Self {
        Self {
            step: Step::Idle,
            activity: WorkClass::Control,
        }
    }
}

impl<B: Copy> ControlTurn<B> {
    pub const fn new(egress: Turn<B>, next: WorkClass) -> Self {
        Self::from_turn(egress, next, WorkClass::Control)
    }

    pub const fn fused(egress: Turn<B>, next: WorkClass) -> Self {
        Self::from_turn(egress, next, WorkClass::Data)
    }

    const fn from_turn(egress: Turn<B>, next: WorkClass, activity: WorkClass) -> Self {
        Self {
            step: DataTurn::new(egress, next),
            activity,
        }
    }
}

impl<B: Block> ControlTurn<B> {
    fn account(&self, policy: &mut policy::Policy) {
        if let Step::Blocked(block) = self.step {
            if matches!(
                (block.wait(), self.activity),
                (Wait::Egress, WorkClass::Data)
            ) {
                policy.block_data();
            }
        }
    }

    /// Applies the selected turn to the same resident slot.
    pub fn apply<K: manifold::raw::Key, T, const N: usize>(
        self,
        mut slot: Entry<'_, K, T, N>,
    ) -> Self {
        match self.step {
            Step::Complete => slot.unlink::<true>(),
            Step::Idle => slot.unlink::<false>(),
            Step::Progress(next) => slot.move_to_back(next.ready_lane()),
            Step::Blocked(block) => {
                let wait = block.wait();
                if !matches!((wait, self.activity), (Wait::Egress, WorkClass::Data))
                    || slot.lane() != Some(Index::<N>::at::<1>())
                {
                    slot.move_to_back(self.activity.blocked_lane(Some(wait)));
                }
            }
        }
        self
    }
}

/// One data quantum and its complete scheduling continuation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DataTurn<B> {
    Complete,
    Progress(WorkClass),
    Blocked(B),
    Idle,
}

impl<B: Copy> DataTurn<B> {
    pub const fn new(egress: Turn<B>, next: WorkClass) -> Self {
        match egress {
            Turn::Complete => Self::Complete,
            Turn::Progress => Self::Progress(next),
            Turn::Blocked(block) => Self::Blocked(block),
            Turn::Idle => Self::Idle,
        }
    }
}

/// The same scheduling steps as [`DataTurn`], named for the control quantum.
type Step<B> = DataTurn<B>;

/// Whether a successful record transaction also makes it runnable.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Activation<B> {
    #[default]
    Keep,
    Activate {
        blocked: Option<B>,
        class: WorkClass,
    },
}

impl<B> Activation<B> {
    pub const fn ready(class: Option<WorkClass>) -> Self {
        match class {
            Some(class) => Self::Activate {
                blocked: None,
                class,
            },
            None => Self::Keep,
        }
    }

    pub const fn data(blocked: Option<B>) -> Self {
        Self::Activate {
            blocked,
            class: WorkClass::Data,
        }
    }

    pub const fn control(blocked: Option<B>) -> Self {
        Self::Activate {
            blocked,
            class: WorkClass::Control,
        }
    }
}

/// Exact amount of scheduler work performed by one drive.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Report {
    pub turns: usize,
    pub completed: usize,
}

/// Admission commits the resident owner or returns its exact rejection.
pub type InsertResult<K, T> = Result<(), Insert<K, T>>;

/// Exact rejection from one bounded resident-domain insertion.
#[must_use = "a rejected resident owner must be handled"]
#[derive(Debug, PartialEq, Eq)]
pub enum Insert<K, T> {
    Full {
        stream: K,
        value: T,
        used: usize,
        limit: usize,
    },
    Occupied {
        stream: K,
        stored: K,
        value: T,
    },
    Excluded {
        stream: K,
        value: T,
        index: usize,
        capacity: usize,
    },
}

impl<K: manifold::raw::Key, T> Insert<K, T> {
    pub(super) fn from_direct(error: direct::Error<K>, value: T) -> Self {
        match error {
            direct::Error::Outside {
                key,
                index,
                capacity,
            } => Self::Excluded {
                stream: key,
                value,
                index,
                capacity,
            },
            direct::Error::Occupied { key, stored } => Self::Occupied {
                stream: key,
                stored,
                value,
            },
        }
    }
}
