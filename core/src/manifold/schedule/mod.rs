//! Allocation-free scheduling over carrier-owned stream records.

pub mod drive;
mod occupied;
mod policy;
mod records;
mod runtime;

use o3::depot::{array::Index, map::direct, queue::indexed::lanes::entry};
pub use occupied::Occupied;
pub use records::Records;
pub use runtime::Runtime;

use crate::manifold;

pub const LANES: usize = 7;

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

    fn park<K: manifold::raw::Key, T, const N: usize>(
        self,
        slot: &mut entry::raw::Slot<'_, K, T, N, true>,
        wait: Wait,
    ) -> Index<N> {
        let lane = self.blocked_lane(Some(wait));
        if lane != Self::Data.ready_lane() || slot.lane() != Some(lane) {
            slot.move_to_back(lane);
        }
        lane
    }
}

/// One control quantum and its complete scheduling continuation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ControlTurn<B> {
    step: DataTurn<B>,
    activity: WorkClass,
}

impl<B> ControlTurn<B> {
    pub const fn from_step(step: DataTurn<B>, activity: WorkClass) -> Self {
        Self { step, activity }
    }

    pub const fn blocked(block: B) -> Self {
        Self::from_step(DataTurn::Blocked(block), WorkClass::Control)
    }

    pub const fn complete() -> Self {
        Self::from_step(DataTurn::Complete, WorkClass::Control)
    }

    pub const fn idle() -> Self {
        Self::from_step(DataTurn::Idle, WorkClass::Control)
    }
}

impl<B: Block> ControlTurn<B> {
    fn account(&self, policy: &mut policy::Policy) {
        if let DataTurn::Blocked(block) = self.step
            && matches!(
                (block.wait(), self.activity),
                (Wait::Egress, WorkClass::Data)
            )
        {
            policy.block_data();
        }
    }

    /// Applies the selected turn to the same resident slot.
    pub fn apply<K: manifold::raw::Key, T, const N: usize>(
        self,
        mut slot: entry::raw::Slot<'_, K, T, N, true>,
    ) -> Self {
        match self.step {
            DataTurn::Complete => slot.unlink::<true>(),
            DataTurn::Idle => slot.unlink::<false>(),
            DataTurn::Progress(next) => slot.move_to_back(next.ready_lane()),
            DataTurn::Blocked(block) => {
                self.activity.park(&mut slot, block.wait());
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
