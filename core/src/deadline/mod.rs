//! Exact, protocol-neutral exchange deadline scheduling.

use core::cmp;
use std::{mem, ptr::NonNull};

use o3::{
    alloc::raw::Block,
    base::time::Positive,
    depot::{self, capacity, heap},
};

use crate::manifold;

pub mod config;
mod exact;
pub mod timeline;
pub use exact::Exact;
/// The exchange phase whose progress authority expires.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Phase {
    Head,
    BodyIdle,
    Total,
    Handler,
    ResponseAdmission,
}

impl Phase {
    const fn rank(self) -> u8 {
        match self {
            Self::Total => 0,
            _ => self as u8 + 1,
        }
    }

    const fn lane(self) -> usize {
        match self {
            Self::Total => 0,
            Self::Head | Self::BodyIdle => 1,
            Self::Handler | Self::ResponseAdmission => 2,
        }
    }
}

/// A positive, non-expiring exchange activation.
/// Wakes carry no [`Phase`]: runnable is not expired authority.
#[repr(u8)]
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub enum WakeReason {
    DeferredOutput,
}

/// The semantic action selected when an exchange-local instant becomes due.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Action<W = WakeReason> {
    Expire(Phase),
    Wake(W),
}

impl<W: Ord> Ord for Action<W> {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        match (self, other) {
            (Self::Expire(left), Self::Expire(right)) => left.rank().cmp(&right.rank()),
            (Self::Expire(_), Self::Wake(_)) => cmp::Ordering::Less,
            (Self::Wake(_), Self::Expire(_)) => cmp::Ordering::Greater,
            (Self::Wake(left), Self::Wake(right)) => left.cmp(right),
        }
    }
}

impl<W: Ord> PartialOrd for Action<W> {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// One effective phase deadline for an exact exchange identity.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Scheduled<P, W = WakeReason> {
    pub at: P,
    pub action: Action<W>,
}

impl<P, W> Scheduled<P, W> {
    pub const fn expire(at: P, phase: Phase) -> Self {
        Self {
            at,
            action: Action::Expire(phase),
        }
    }

    pub const fn wake(at: P, reason: W) -> Self {
        Self {
            at,
            action: Action::Wake(reason),
        }
    }
}

impl<P: Ord, W: Ord> Ord for Scheduled<P, W> {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        self.at
            .cmp(&other.at)
            .then_with(|| self.action.cmp(&other.action))
    }
}

impl<P: Ord, W: Ord> PartialOrd for Scheduled<P, W> {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Effect of one committed book mutation on its externally armed minimum.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Mutation {
    Unchanged,
    Contents,
    Earliest,
}

impl Mutation {
    pub const fn is_earliest(self) -> bool {
        matches!(self, Self::Earliest)
    }

    fn between<P: PartialEq>(before: Option<P>, after: Option<P>) -> Self {
        if before == after {
            Self::Contents
        } else {
            Self::Earliest
        }
    }
}

impl Mutation {
    fn at(position: usize) -> Self {
        if position == 0 {
            Self::Earliest
        } else {
            Self::Contents
        }
    }
}

/// A schedule request that cannot name a live slot in this fixed domain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error<K> {
    OutOfRange { key: K, capacity: usize },
    Conflict { requested: K, current: K },
}

/// One due entry removed from the exact book.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Expired<K, P, W = WakeReason> {
    pub key: K,
    pub scheduled: Scheduled<P, W>,
}

/// Result of visiting at most one due entry in a deadline book.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use = "account for renewal work and preserve the current minimum"]
pub enum Poll<T> {
    Idle,
    /// An idle deadline was renewed. Account for this work before polling again,
    /// and preserve or rearm the book's current minimum.
    Renewed,
    Expired(T),
}

/// Fixed-capacity deadline storage.
pub trait Book<K: manifold::raw::Key, P: Copy + Ord, W: Copy + Ord = WakeReason> {
    fn schedule(&mut self, key: K, item: Scheduled<P, W>) -> Result<(), Error<K>>;
    fn cancel(&mut self, key: K) -> Mutation;
    fn cancel_one(&mut self, key: K, action: Action<W>) -> Mutation;
    fn peek(&self) -> Option<(K, Scheduled<P, W>)>;
    fn poll_due(&mut self, now: P) -> Poll<Expired<K, P, W>>;
    /// Drains lazy renewals until an expiry or an idle book is reached.
    /// This may visit every resident entry; event-loop turns use `poll_due` to
    /// bound renewal work before yielding to other connections.
    fn pop_due(&mut self, now: P) -> Option<Expired<K, P, W>> {
        loop {
            match self.poll_due(now) {
                Poll::Idle => return None,
                Poll::Renewed => {}
                Poll::Expired(item) => return Some(item),
            }
        }
    }
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// One-allocation total, ingress, work, and wake agenda. Separate ingress and
/// work lanes allow duplex body receipt and application work to overlap.
pub struct Agenda<K: manifold::raw::Key, P: Copy + Ord, W: Copy + Ord = WakeReason> {
    heap: Heap<K, Scheduled<P, W>, Lane<P, W>, NonNull<Lane<P, W>>>,
}

#[derive(Clone, Copy)]
struct Lane<P, W> {
    phases: timeline::Timeline<P>,
    wake: Option<Wake<P, W>>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct Wake<P, W = WakeReason> {
    at: P,
    reason: W,
}

const _: () = {
    assert!(mem::size_of::<Wake<u64>>() <= mem::size_of::<Scheduled<u64>>());
    assert!(mem::align_of::<Wake<u64>>() == mem::align_of::<Scheduled<u64>>());
};

type Heap<K, P, R = (), X = ()> =
    Block<heap::raw::Capacity<(K, P), u32, R, capacity::Count, true>, u32, X>;

fn position<K: manifold::raw::Key, P, R, X>(
    heap: &Heap<K, P, R, X>,
    key: K,
) -> Result<u32, Error<K>> {
    let positions = heap.tail();
    let Some(&position) = positions.get(depot::raw::Address::index(key)) else {
        return Err(Error::OutOfRange {
            key,
            capacity: positions.len(),
        });
    };
    if position != u32::MAX {
        // SAFETY: these private books retain the initialized prefix/reverse bijection.
        let current = unsafe { heap.heap_value(position as usize) }.0;
        if current != key {
            return Err(Error::Conflict {
                requested: key,
                current,
            });
        }
    }
    Ok(position)
}

impl<P: Copy + Ord, W: Copy + Ord> Lane<P, W> {
    const EMPTY: Self = Self {
        phases: timeline::Timeline::EMPTY,
        wake: None,
    };

    fn get(&self, action: Action<W>) -> Option<Scheduled<P, W>> {
        self.resident(action).filter(|item| item.action == action)
    }

    fn resident(&self, action: Action<W>) -> Option<Scheduled<P, W>> {
        match action {
            Action::Expire(phase) => self
                .phases
                .resident(phase)
                .map(|item| Scheduled::expire(item.at, item.phase)),
            Action::Wake(_) => self.wake.map(|item| Scheduled::wake(item.at, item.reason)),
        }
    }

    /// Installs `item` as this lane's resident for its action and returns the lane's
    /// resulting minimum. The installed item is already included in that minimum.
    fn set(&mut self, item: Scheduled<P, W>) -> Scheduled<P, W> {
        match item.action {
            Action::Expire(phase) => {
                self.phases.set(item.at, phase);
            }
            Action::Wake(reason) => {
                self.wake = Some(Wake {
                    at: item.at,
                    reason,
                });
            }
        };
        self.next().unwrap_or(item)
    }

    fn retire(&mut self, action: Action<W>) {
        match action {
            Action::Expire(phase) => self.phases.clear_phase(phase),
            Action::Wake(reason) => {
                if self.wake.is_some_and(|item| item.reason == reason) {
                    self.wake = None;
                }
            }
        }
    }

    fn next(&self) -> Option<Scheduled<P, W>> {
        self.phases
            .next()
            .map(|item| Scheduled::expire(item.at, item.phase))
            .into_iter()
            .chain(self.wake.map(|item| Scheduled::wake(item.at, item.reason)))
            .min()
    }
}

impl<K: manifold::raw::Key, P: Copy + Ord, W: Copy + Ord> Agenda<K, P, W> {
    pub fn try_new(capacity: capacity::Count) -> Result<Self, heap::Error> {
        Ok(Self {
            heap: heap::raw::Capacity::try_new(capacity)?.repeat(Lane::EMPTY)?,
        })
    }

    pub fn transition<N, F>(
        &mut self,
        key: K,
        config: &config::Config,
        change: timeline::Transition,
        now: N,
        add: F,
    ) -> Result<(), Error<K>>
    where
        N: Copy,
        F: FnMut(N, Positive) -> P,
    {
        let position = position(&self.heap, key)?;
        if change == timeline::Transition::BodyProgress {
            if position != u32::MAX {
                // SAFETY: the exact live key retains its initialized resident plane.
                unsafe { self.heap.resident_mut(key) }
                    .phases
                    .progress(config, now, add);
            }
            return Ok(());
        }
        if change == timeline::Transition::Retired {
            drop(add);
            if position != u32::MAX {
                // SAFETY: the same exclusive book retains this resolved member.
                unsafe { heap::raw::Source::remove(&mut self.heap, position as usize) };
            }
            return Ok(());
        }
        // SAFETY: position admitted the key to this fully initialized resident plane.
        let lane = unsafe { self.heap.resident_mut(key) };
        if position == u32::MAX {
            *lane = Lane::EMPTY;
            if lane.phases.apply(config, change, now, add) == timeline::Change::Unchanged {
                return Ok(());
            }
            let Some(next) = lane.next() else {
                return Ok(());
            };
            // SAFETY: this absent physical index leaves one spare dense position.
            unsafe { heap::raw::Source::append(&mut self.heap, (key, next)) };
        } else {
            if lane.phases.apply(config, change, now, add) == timeline::Change::Unchanged {
                return Ok(());
            }
            match lane.next() {
                // SAFETY: the retained reverse position is still initialized.
                Some(next) if unsafe { self.heap.heap_value(position as usize) }.1 != next => {
                    // SAFETY: this update preserves the same key and resident lane.
                    unsafe {
                        heap::raw::Source::replace::<true>(
                            &mut self.heap,
                            position as usize,
                            (key, next),
                        )
                    };
                }
                Some(_) => {}
                None => {
                    // SAFETY: the same resolved membership is removed exactly once.
                    unsafe { heap::raw::Source::remove(&mut self.heap, position as usize) };
                }
            }
        }
        Ok(())
    }
}

impl<K: manifold::raw::Key, P: Copy + Ord, W: Copy + Ord> Book<K, P, W> for Agenda<K, P, W> {
    fn schedule(&mut self, key: K, item: Scheduled<P, W>) -> Result<(), Error<K>> {
        let position = position(&self.heap, key)?;
        // SAFETY: the original key admission retains this initialized resident.
        let lane = unsafe { self.heap.resident_mut(key) };
        if position == u32::MAX {
            *lane = Lane::EMPTY;
            let minimum = lane.set(item);
            // SAFETY: absent membership in this domain leaves one spare dense slot.
            unsafe { heap::raw::Source::append(&mut self.heap, (key, minimum)) };
        } else {
            if lane.resident(item.action) == Some(item) {
                return Ok(());
            }
            let minimum = lane.set(item);
            // SAFETY: the update keeps this member's full identity and resident.
            unsafe {
                heap::raw::Source::replace::<true>(
                    &mut self.heap,
                    position as usize,
                    (key, minimum),
                )
            };
        }
        Ok(())
    }

    fn cancel(&mut self, key: K) -> Mutation {
        let Ok(position) = position(&self.heap, key) else {
            return Mutation::Unchanged;
        };
        if position == u32::MAX {
            return Mutation::Unchanged;
        }
        // SAFETY: the full key still owns this resolved initialized member.
        unsafe { heap::raw::Source::remove(&mut self.heap, position as usize) };
        Mutation::at(position as usize)
    }

    fn cancel_one(&mut self, key: K, action: Action<W>) -> Mutation {
        let Ok(position) = position(&self.heap, key) else {
            return Mutation::Unchanged;
        };
        if position == u32::MAX {
            return Mutation::Unchanged;
        }
        // SAFETY: the same full key owns the initialized resident lane.
        let lane = unsafe { self.heap.resident_mut(key) };
        if lane.get(action).is_none() {
            return Mutation::Unchanged;
        }
        lane.retire(action);
        match lane.next() {
            Some(next) if position == 0 => {
                // SAFETY: this unchanged root remains initialized before replacement.
                let change = if unsafe { self.heap.heap_value(0) }.1 == next {
                    Mutation::Contents
                } else {
                    Mutation::Earliest
                };
                // SAFETY: original set_min repairs this same member with the changed priority.
                unsafe { heap::raw::Source::replace::<false>(&mut self.heap, 0, (key, next)) };
                change
            }
            Some(next) => {
                // SAFETY: original set_min retains this key and repairs its admitted position.
                let (position, _) = unsafe {
                    heap::raw::Source::replace::<false>(
                        &mut self.heap,
                        position as usize,
                        (key, next),
                    )
                };
                Mutation::at(position)
            }
            None => {
                // SAFETY: the resolved member has no remaining deadline action.
                unsafe { heap::raw::Source::remove(&mut self.heap, position as usize) };
                Mutation::at(position as usize)
            }
        }
    }

    fn peek(&self) -> Option<(K, Scheduled<P, W>)> {
        // SAFETY: this owner preserves its initialized heap prefix between calls.
        unsafe { self.heap.heap_first() }.copied()
    }

    fn poll_due(&mut self, now: P) -> Poll<Expired<K, P, W>> {
        // SAFETY: this exclusive owner retains its initialized minimum.
        let Some(entry) = (unsafe { self.heap.heap_first() }) else {
            return Poll::Idle;
        };
        if entry.1.at > now {
            return Poll::Idle;
        }
        let (key, item) = *entry;
        let (next, renewed) = {
            // SAFETY: the selected dense key belongs to this initialized resident plane.
            let lane = unsafe { self.heap.resident_mut(key) };
            let renewed = item.action == Action::Expire(Phase::BodyIdle)
                && lane.phases.refresh(item.at) == timeline::Change::Changed;
            if !renewed {
                lane.retire(item.action);
            }
            (lane.next(), renewed)
        };
        match next {
            Some(next) => {
                // SAFETY: the same selected minimum and resident retain this full key.
                unsafe { heap::raw::Source::replace::<true>(&mut self.heap, 0, (key, next)) };
            }
            None => {
                // SAFETY: the selected minimum is still this book's initialized root.
                unsafe { heap::raw::Source::remove(&mut self.heap, 0) };
            }
        }
        if renewed {
            Poll::Renewed
        } else {
            Poll::Expired(Expired {
                key,
                scheduled: item,
            })
        }
    }

    fn len(&self) -> usize {
        heap::raw::Source::len(&self.heap) as usize
    }
}
