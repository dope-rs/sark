//! Allocation-free scheduling over carrier-owned stream records.

pub mod drive;
mod occupied;
mod policy;
mod records;
mod runtime;
mod sealed;
pub mod seat;

use o3::depot::{
    array::Index,
    capacity,
    map::keyed::exact::{self, phase},
    queue::indexed::lanes::entry,
};
pub use occupied::Occupied;
pub use records::Records;
pub use runtime::Runtime;
pub(in crate::manifold::schedule) use sealed::Sealed;

use crate::manifold;

pub const LANES: usize = 7;

type Slot<'a, K, T, const N: usize, P = phase::Occupied> = entry::raw::Slot<'a, K, T, N, P>;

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

    pub const fn egress_lane<const N: usize>(self, full: bool) -> Index<N> {
        if full {
            self.blocked_lane(Some(Wait::Egress))
        } else {
            self.ready_lane()
        }
    }

    pub const fn blocked_lane<const N: usize>(self, blocked: Option<Wait>) -> Index<N> {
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

    fn park<K: manifold::Key, T, const N: usize>(
        self,
        slot: &mut Slot<'_, K, T, N>,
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
    pub fn apply<K: manifold::Key, T, const N: usize>(self, mut slot: Slot<'_, K, T, N>) -> Self {
        match self.step {
            DataTurn::Complete => slot.retire(),
            DataTurn::Idle => slot.idle(),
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
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Activation<B> {
    pub(super) blocked: Option<B>,
    pub(super) class: WorkClass,
}

impl<B> Activation<B> {
    pub const fn data(blocked: Option<B>) -> Self {
        Self {
            blocked,
            class: WorkClass::Data,
        }
    }

    pub const fn control(blocked: Option<B>) -> Self {
        Self {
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

pub trait Limit: Sealed {
    type Refusal<K: manifold::Key>: From<exact::Refusal<K>>;

    fn check<K: manifold::Key>(usage: Self::Usage, stream: K) -> Result<(), Self::Refusal<K>>;
}

impl Limit for () {
    type Refusal<K: manifold::Key> = exact::Refusal<K>;

    fn check<K: manifold::Key>((): Self::Usage, _: K) -> Result<(), Self::Refusal<K>> {
        Ok(())
    }
}

impl Limit for capacity::Count {
    type Refusal<K: manifold::Key> = Insert<K>;

    fn check<K: manifold::Key>(
        (used, limit): Self::Usage,
        stream: K,
    ) -> Result<(), Self::Refusal<K>> {
        if used == limit {
            return Err(Insert::Full {
                stream,
                used,
                limit,
            });
        }
        Ok(())
    }
}

/// Exact rejection from one bounded resident-domain insertion.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum Insert<K> {
    Physical(exact::Refusal<K>),
    Full {
        stream: K,
        used: usize,
        limit: usize,
    },
}

impl<K> From<exact::Refusal<K>> for Insert<K> {
    fn from(error: exact::Refusal<K>) -> Self {
        Self::Physical(error)
    }
}
