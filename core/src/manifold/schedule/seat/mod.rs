pub mod exchange;
mod sealed;

pub(super) use sealed::Sealed;
use std::{cell, marker};

use dope_core::driver::schedule::clock::{Deadline, Moment};
use o3::{
    alloc,
    depot::{
        capacity::Count,
        heap::{self, keyed},
        index::set,
        map::{
            self,
            keyed::exact::{self, phase},
        },
        queue::{
            indexed::lanes::{self, Position},
            links::Index,
            pool,
        },
    },
};

use crate::manifold::{
    self,
    schedule::{
        Activation, Block, LANES, Runtime, Slot, Wait, Wake, WorkClass, drive, policy::Policy,
        runtime,
    },
};

#[derive(Debug)]
pub enum Build {
    Storage(alloc::Error),
    Deadlines(heap::Error),
}

type Timers<'d> = keyed::Table<Index, Deadline<'d>>;

pub struct Timer<'a, 'd>(&'a mut Timers<'d>);

pub struct Disarmed(());

type Held<'a, 'd, K, V, B, const N: usize = LANES> = Occupied<'a, K, V, B, N, Timer<'a, 'd>>;
type Cleared<'a, K, V, B, const N: usize = LANES> = Occupied<'a, K, V, B, N, Disarmed>;

pub struct Free<'a, 'd, K: manifold::Key, V, B: Block, const N: usize = LANES> {
    slot: Slot<'a, K, V, N, phase::Vacant>,
    policy: &'a mut Policy,
    timers: &'a mut Timers<'d>,
    block: marker::PhantomData<B>,
}

pub struct Due<'a, 'd, K: manifold::Key, V, B: Block, const N: usize, S> {
    rows: &'a mut Runtime<K, V, B, N, S>,
    root: keyed::Minimum<'a, Index, Deadline<'d>, (), ()>,
}

type Pick<'a, 'd, K, V, B, const N: usize> =
    map::Entry<(Held<'a, 'd, K, V, B, N>, bool), Free<'a, 'd, K, V, B, N>>;
type Pair<'a, 'd, K, V, B, const N: usize, S> = (Held<'a, 'd, K, V, B, N>, Position<'a, S>);
type Choice<'a, 'd, K, V, B, const N: usize, S> = (Pick<'a, 'd, K, V, B, N>, Position<'a, S>);

type Open<'a, 'd, K, V, B, const N: usize, T, U, Tag, const M: usize> =
    Seats<'d, K, V, B, N, pool::Paired<'a, T, U, Tag, M>>;
type Join<S, T> = Result<T, (S, alloc::Error)>;

pub struct Seats<'d, K: manifold::Key, V, B: Block, const N: usize, S> {
    rows: Runtime<K, V, B, N, S>,
    timers: Timers<'d>,
}

impl<'a, 'd, K: manifold::Key, V, B: Block, const N: usize, Tag, const M: usize>
    Seats<'d, K, V, B, N, &'a set::State<Tag, usize, M>>
{
    pub fn try_new(issuer: lanes::Issuer<'a, Tag, M>) -> Result<Self, Build> {
        let slots = issuer.try_table().map_err(Build::Storage)?;
        let timers =
            keyed::Table::try_new(Count::new(slots.limit() as u32)).map_err(Build::Deadlines)?;
        Ok(Self::new(slots, timers, Policy::default()))
    }

    pub fn try_pair<T, U>(
        mut self,
        first: Count,
        second: Count,
    ) -> Join<Self, Open<'a, 'd, K, V, B, N, T, U, Tag, M>> {
        match lanes::Issuer::try_pair(self.rows.records.slots, first, second) {
            Ok(slots) => Ok(Seats::new(slots, self.timers, self.rows.policy)),
            Err((slots, error)) => {
                self.rows.records.slots = slots;
                Err((self, error))
            }
        }
    }
}

impl<'a, 'd, K: manifold::Key, V, B: Block, const N: usize, T, U, Tag, const M: usize>
    From<Open<'a, 'd, K, V, B, N, T, U, Tag, M>>
    for Seats<'d, K, V, B, N, &'a set::State<Tag, usize, M>>
{
    fn from(seats: Open<'a, 'd, K, V, B, N, T, U, Tag, M>) -> Self {
        let slots = seats.rows.records.slots.into();
        Self::new(slots, seats.timers, seats.rows.policy)
    }
}

impl<'d, K: manifold::Key, V, B: Block, const N: usize, S> Seats<'d, K, V, B, N, S> {
    fn new(slots: lanes::Table<K, V, N, S>, timers: Timers<'d>, policy: Policy) -> Self {
        Self {
            rows: runtime::bind(slots, policy),
            timers,
        }
    }

    pub fn rows(&self) -> &Runtime<K, V, B, N, S> {
        &self.rows
    }

    pub fn deadline(&self) -> Option<Deadline<'d>> {
        Some(self.timers.first()?.1)
    }

    pub fn due(&mut self, now: Moment<'d>) -> Option<Due<'_, 'd, K, V, B, N, S>> {
        let root = self.timers.minimum()?;
        (*root.priority() <= Deadline::from(now)).then_some(Due {
            rows: &mut self.rows,
            root,
        })
    }

    pub fn select(&mut self, key: K) -> Result<Choice<'_, 'd, K, V, B, N, S>, exact::Refusal<K>> {
        let full = self.rows.len() == self.rows.capacity();
        let (slot, position) = Position::entry(&mut self.rows.records.slots, key)?;
        let policy = &mut self.rows.policy;
        let timers = &mut self.timers;
        let entry = match slot {
            map::Entry::Occupied(slot) => {
                map::Entry::Occupied((Occupied::new(slot, policy).bind(Timer(timers)), full))
            }
            map::Entry::Vacant(slot) => map::Entry::Vacant(Free {
                slot,
                policy,
                timers,
                block: marker::PhantomData,
            }),
        };
        Ok((entry, position))
    }

    pub fn entry(&mut self, key: K) -> Option<Pair<'_, 'd, K, V, B, N, S>> {
        let (row, position) = self.rows.paired_entry(key)?;
        Some((row.bind(Timer(&mut self.timers)), position))
    }

    pub fn scan(
        &mut self,
        indices: impl Iterator<Item = usize>,
    ) -> Option<Pair<'_, 'd, K, V, B, N, S>> {
        let (row, position) = self.rows.paired_scan(indices)?;
        Some((row.bind(Timer(&mut self.timers)), position))
    }

    pub fn wake(&mut self, wake: Wake<K>) -> usize {
        self.rows.wake(wake)
    }

    pub fn wake_egress(&mut self) {
        self.rows.wake_egress();
    }

    pub fn round(&mut self) -> Round<'_, 'd, K, V, B, N, S> {
        Round {
            driver: self.rows.round(),
            timers: &mut self.timers,
        }
    }
}

pub struct Round<'a, 'd, K: manifold::Key, V, B: Block, const N: usize, S> {
    driver: drive::Round<'a, K, V, B, N, false, S>,
    timers: &'a mut Timers<'d>,
}

pub struct Turn<'a, 'd, K: manifold::Key, V, B: Block, const N: usize> {
    slot: Slot<'a, K, V, N>,
    advance: drive::Advance<'a, K, B>,
    timers: &'a mut Timers<'d>,
}

type Work<'a, 'd, K, V, B, const N: usize, S> = (Turn<'a, 'd, K, V, B, N>, Position<'a, S>);

impl<'d, K: manifold::Key, V, B: Block, const N: usize, S> Round<'_, 'd, K, V, B, N, S> {
    pub fn next_entry(&mut self) -> Option<Work<'_, 'd, K, V, B, N, S>> {
        let (slot, advance, position) = self.driver.next_paired()?;
        Some((
            Turn {
                slot,
                advance,
                timers: self.timers,
            },
            position,
        ))
    }

    pub fn finish(self) -> super::Report {
        self.driver.finish().1
    }
}

/// One admitted resident owner.
#[must_use = "an occupied entry retains its exclusive schedule borrow"]
pub struct Occupied<'a, K: manifold::Key, T, B: Block, const N: usize = LANES, D = ()> {
    slot: Slot<'a, K, T, N>,
    policy: &'a mut Policy,
    timer: D,
    block: marker::PhantomData<cell::Cell<B>>,
}

impl<'a, K: manifold::Key, T, B: Block, const N: usize> Occupied<'a, K, T, B, N> {
    pub(super) const fn new(slot: Slot<'a, K, T, N>, policy: &'a mut Policy) -> Self {
        Self {
            slot,
            policy,
            timer: (),
            block: marker::PhantomData,
        }
    }

    pub fn into_inner(self) -> Slot<'a, K, T, N> {
        self.slot
    }

    pub fn discard(self) {
        self.slot.retire();
    }
}

impl<'a, K: manifold::Key, T, B: Block, const N: usize, D> Occupied<'a, K, T, B, N, D> {
    fn bind<U>(self, timer: U) -> Occupied<'a, K, T, B, N, U> {
        Occupied {
            slot: self.slot,
            policy: self.policy,
            timer,
            block: self.block,
        }
    }

    pub fn key(&self) -> K {
        self.slot.key()
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.slot.get_mut()
    }

    pub fn activate(&mut self, next: Activation<B>) {
        let Activation { blocked, class } = next;
        let wait = blocked.map(Block::wait);
        let lane = class.blocked_lane(wait);
        if self.slot.lane() != Some(lane) {
            self.slot.move_to_back(lane);
        }
        if matches!((class, wait), (WorkClass::Data, Some(Wait::Egress))) {
            self.policy.block_data();
        }
    }

    pub fn wake_egress(&mut self) {
        self.slot.move_all(
            WorkClass::Control.blocked_lane(Some(Wait::Egress)),
            WorkClass::Control.ready_lane(),
        );
        self.policy.release_data();
    }
}

impl<'a, 'd, K: manifold::Key, V, B: Block, const N: usize> Free<'a, 'd, K, V, B, N> {
    pub fn insert(self, value: V, at: Option<Deadline<'d>>) -> Held<'a, 'd, K, V, B, N> {
        let slot = self.slot.insert(value);
        if let Some(at) = at {
            sealed::vacant(self.timers, (&slot).into()).insert(at);
        }
        Occupied::new(slot, self.policy).bind(Timer(self.timers))
    }
}

impl<'a, K: manifold::Key, V, B: Block, const N: usize> Held<'a, '_, K, V, B, N> {
    pub fn disarm(self) -> Cleared<'a, K, V, B, N> {
        sealed::cancel(&self.slot, self.timer.0);
        self.bind(Disarmed(()))
    }
}

impl<K: manifold::Key, V, B: Block, const N: usize> Cleared<'_, K, V, B, N> {
    pub fn discard(self) {
        self.slot.retire();
    }
}

impl<'a, K: manifold::Key, V, B: Block, const N: usize, S> Due<'a, '_, K, V, B, N, S> {
    pub fn remove(self) -> (Cleared<'a, K, V, B, N>, Position<'a, S>) {
        let (index, _) = self.root.remove();
        let (slot, position) = sealed::adopt(&mut self.rows.records.slots, index);
        (
            Occupied::new(slot, &mut self.rows.policy).bind(Disarmed(())),
            position,
        )
    }
}

impl<K: manifold::Key, V, B: Block, const N: usize> Turn<'_, '_, K, V, B, N> {
    pub fn work(&mut self) -> (WorkClass, K, &mut V) {
        (self.advance.class(), self.slot.key(), self.slot.get_mut())
    }

    pub fn blocked(self, block: B) {
        let lane = self.advance.class().park(self.slot, block.wait());
        self.advance.parked(lane);
    }

    pub fn progress(self, next: WorkClass) {
        self.advance.progress(self.slot, next);
    }

    pub fn idle(mut self) {
        let class = self.advance.class();
        self.slot.idle();
        self.advance.record(class);
    }

    pub fn complete(self) {
        let class = self.advance.class();
        sealed::cancel(&self.slot, self.timers);
        self.slot.retire();
        self.advance.completed(class);
    }
}
