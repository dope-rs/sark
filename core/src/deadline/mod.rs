//! Exact, protocol-neutral exchange deadline scheduling.

use core::cmp;
use std::{mem, ops::Add, ptr::NonNull};

use o3::depot::{
    capacity,
    heap::{self, keyed},
    map,
};

use crate::manifold;

pub mod config;
pub mod control;
mod exact;
pub mod staging;
pub mod timeline;
pub use exact::Exact;
type ResidentTree<K, V, R> = keyed::raw::Table<K, V, R, NonNull<R>>;

/// The exchange phase whose progress authority expires.
#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Phase {
    Total,
    Head,
    BodyIdle,
    Handler,
    ResponseAdmission,
}

impl Phase {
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
            (Self::Expire(left), Self::Expire(right)) => left.cmp(right),
            (Self::Wake(left), Self::Wake(right)) => left.cmp(right),
            (Self::Expire(_), Self::Wake(_)) => cmp::Ordering::Less,
            (Self::Wake(_), Self::Expire(_)) => cmp::Ordering::Greater,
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

impl<P: Ord, W: Ord> Ord for Scheduled<P, W> {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        match self.at.cmp(&other.at) {
            cmp::Ordering::Equal => self.action.cmp(&other.action),
            order => order,
        }
    }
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

    fn changed(earliest: bool) -> Self {
        if earliest {
            Self::Earliest
        } else {
            Self::Contents
        }
    }

    fn cancel<K: manifold::raw::Key, P: Copy + Ord, R, X>(
        heap: &mut keyed::raw::Table<K, P, R, X>,
        key: K,
    ) -> Self {
        match heap.try_entry(key) {
            Ok(map::Entry::Occupied(row)) => Self::changed(row.remove() == 0),
            _ => Self::Unchanged,
        }
    }
}

/// One due entry removed from the exact book.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Expired<K, P, W = WakeReason> {
    pub key: K,
    pub scheduled: Scheduled<P, W>,
}

/// The due head of an exclusively borrowed book. Dropping it leaves the head scheduled.
pub struct Due<'a, K, P>(keyed::raw::Minimum<'a, K, Scheduled<P>, (), ()>);

impl<K: manifold::raw::Key, P: Copy + Ord> Due<'_, K, P> {
    pub fn remove(self) -> Expired<K, P> {
        let (key, item) = self.0.remove();
        Expired {
            key,
            scheduled: item,
        }
    }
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
    fn schedule(&mut self, key: K, item: Scheduled<P, W>) -> Result<(), keyed::Error<K>>;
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
    heap: ResidentTree<K, Scheduled<P, W>, Lane<P, W>>,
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

    fn set(&mut self, item: Scheduled<P, W>) {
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
        }
    }

    fn retire(&mut self, action: Action<W>) {
        match action {
            Action::Expire(phase) => self.phases.clear_phase(phase),
            Action::Wake(_) => self.wake = None,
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
            heap: keyed::raw::Table::repeat(capacity, Lane::EMPTY)?,
        })
    }

    pub fn transition(
        &mut self,
        key: K,
        config: &config::Config,
        change: timeline::Transition,
        now: impl Copy + Add<config::Window, Output = P>,
    ) -> Result<(), keyed::Error<K>> {
        match self.heap.try_entry(key)? {
            map::Entry::Vacant(mut row) => {
                if matches!(
                    change,
                    timeline::Transition::BodyProgress | timeline::Transition::Retired
                ) {
                    return Ok(());
                }
                let lane = row.resident();
                *lane = Lane::EMPTY;
                if lane.phases.apply(config, change, now) == timeline::Change::Changed
                    && let Some(next) = lane.next()
                {
                    row.insert(next);
                }
            }
            map::Entry::Occupied(mut row) => match change {
                timeline::Transition::BodyProgress => {
                    row.resident().phases.progress(config, now);
                }
                timeline::Transition::Retired => {
                    row.remove();
                }
                change => {
                    let lane = row.resident();
                    if lane.phases.apply(config, change, now) == timeline::Change::Changed {
                        let next = lane.next();
                        if next != Some(row.value()) {
                            row.commit(next);
                        }
                    }
                }
            },
        }
        Ok(())
    }
}

impl<K: manifold::raw::Key, P: Copy + Ord, W: Copy + Ord> Book<K, P, W> for Agenda<K, P, W> {
    fn schedule(&mut self, key: K, item: Scheduled<P, W>) -> Result<(), keyed::Error<K>> {
        match self.heap.try_entry(key)? {
            map::Entry::Vacant(mut row) => {
                let lane = row.resident();
                *lane = Lane::EMPTY;
                lane.set(item);
                row.insert(item);
            }
            map::Entry::Occupied(mut row) => {
                let current = row.value();
                let lane = row.resident();
                let old = lane.resident(item.action);
                if old == Some(item) {
                    return Ok(());
                }
                lane.set(item);
                let next = if item < current {
                    item
                } else if old == Some(current) {
                    lane.next().unwrap_or(item)
                } else {
                    return Ok(());
                };
                row.replace(next);
            }
        }
        Ok(())
    }

    fn cancel(&mut self, key: K) -> Mutation {
        Mutation::cancel(&mut self.heap, key)
    }

    fn cancel_one(&mut self, key: K, action: Action<W>) -> Mutation {
        let Ok(map::Entry::Occupied(mut row)) = self.heap.try_entry(key) else {
            return Mutation::Unchanged;
        };
        let first = row.value().action;
        let lane = row.resident();
        if lane.get(action).is_none() {
            return Mutation::Unchanged;
        }
        lane.retire(action);
        if first != action {
            return Mutation::Contents;
        }
        let next = lane.next();
        Mutation::changed(row.commit(next) == 0)
    }

    fn peek(&self) -> Option<(K, Scheduled<P, W>)> {
        self.heap.first()
    }

    fn poll_due(&mut self, now: P) -> Poll<Expired<K, P, W>> {
        let Some(head) = self.heap.first_mut().filter(|head| head.priority.at <= now) else {
            return Poll::Idle;
        };
        let item = head.priority;
        let mut row = head.row;
        let key = row.key();
        let lane = row.resident();
        let renewed = item.action == Action::Expire(Phase::BodyIdle)
            && lane.phases.refresh(item.at) == timeline::Change::Changed;
        if !renewed {
            lane.retire(item.action);
        }
        let next = lane.next();
        row.commit(next);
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
        self.heap.len()
    }

    fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }
}
