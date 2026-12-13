use std::{borrow::BorrowMut, convert::Infallible, ops::Deref, ptr::NonNull};

use dope_core::driver::schedule::clock::{Deadline, Moment};
use o3::depot::{
    array,
    capacity::Count,
    heap::{self, keyed},
    map::{self, keyed::exact::phase},
    queue::{indexed::lanes::entry, links::Index},
};

use crate::{
    deadline::{
        Lane, Phase, Poll, Scheduled,
        config::Config,
        control::{Disabled, Due},
        staging::{Fit, Staging, Store},
        timeline::Transition,
    },
    manifold::{
        self,
        schedule::{
            Insert, Records, Slot,
            seat::{Sealed, sealed},
        },
    },
};

pub trait Policy<'d>: Sealed {
    type State: Clock<'d>;

    fn try_clock(&self, count: Count) -> Result<Self::State, heap::Error>;
}

pub trait Clock<'d>: Sealed + Sized + 'd {
    type Link<'a>: BorrowMut<Self>
    where
        Self: 'a;

    fn link(&mut self) -> Self::Link<'_>;
    fn active(&mut self) -> Option<&mut Active<'d>>;
    fn deadline(&self) -> Option<Deadline<'d>>;
}

type Plane<'d> = Lane<Deadline<'d>, Infallible>;

pub struct Active<'d> {
    config: Config,
    pending: Staging<Index>,
    heap: keyed::Table<Index, Scheduled<Deadline<'d>, Infallible>, Plane<'d>, NonNull<Plane<'d>>>,
}

impl Policy<'_> for Disabled {
    type State = ();

    fn try_clock(&self, _: Count) -> Result<(), heap::Error> {
        Ok(())
    }
}

impl<'d> Policy<'d> for Config {
    type State = Active<'d>;

    fn try_clock(&self, count: Count) -> Result<Self::State, heap::Error> {
        Ok(Active {
            config: *self,
            pending: Staging::EMPTY,
            heap: keyed::Table::repeat(count, Lane::EMPTY)?,
        })
    }
}

impl<'d> Clock<'d> for () {
    type Link<'a> = ();

    fn link(&mut self) {
        *self
    }

    fn active(&mut self) -> Option<&mut Active<'d>> {
        None
    }

    fn deadline(&self) -> Option<Deadline<'d>> {
        None
    }
}

impl<'d> Clock<'d> for Active<'d> {
    type Link<'a>
        = &'a mut Self
    where
        Self: 'a;

    fn link(&mut self) -> &mut Self {
        self
    }

    fn active(&mut self) -> Option<&mut Self> {
        Some(self)
    }

    fn deadline(&self) -> Option<Deadline<'d>> {
        self.heap.first_ref().map(|(_index, item)| item.at)
    }
}

impl<'d> Active<'d> {
    fn flush(&mut self, now: Moment<'d>) {
        let Some((index, draft)) = self.pending.take() else {
            return;
        };
        let mut lane = Lane::EMPTY;
        draft.replay(&mut lane.phases, index, &self.config, &(), now);
        if let Some(next) = lane.phases.next() {
            let mut row = sealed::vacant(&mut self.heap, index);
            *row.resident() = lane;
            row.insert(Scheduled::expire(next.at, next.phase));
        }
    }
}

pub struct Streams<K: manifold::Key, V, const N: usize, E> {
    rows: Records<K, V, N, Count>,
    timers: E,
}

pub struct Bound<
    'a,
    'd: 'a,
    K: manifold::Key,
    V,
    const N: usize,
    E: Clock<'d>,
    F: entry::raw::Phase = phase::Occupied,
> {
    slot: Slot<'a, K, V, N, F>,
    clock: E::Link<'a>,
}

type Free<'a, 'd, K, V, const N: usize, E> = Bound<'a, 'd, K, V, N, E, phase::Vacant>;
type Pick<'a, 'd, K, V, const N: usize, E> =
    map::Entry<Bound<'a, 'd, K, V, N, E>, Free<'a, 'd, K, V, N, E>>;

impl<'d, K: manifold::Key, V, const N: usize, E: Clock<'d>> Streams<K, V, N, E> {
    pub fn try_attach(
        rows: Records<K, V, N, Count>,
        policy: &impl Policy<'d, State = E>,
    ) -> Result<Self, heap::Error> {
        let timers = policy.try_clock(Count::new(rows.capacity() as u32))?;
        Ok(Self { rows, timers })
    }

    pub fn rows(&self) -> &Records<K, V, N, Count> {
        &self.rows
    }

    pub fn deadline(&self) -> Option<Deadline<'d>> {
        self.timers.deadline()
    }

    pub fn flush(&mut self, now: Moment<'d>) {
        if let Some(active) = self.timers.active() {
            active.flush(now);
        }
    }

    pub fn due(&mut self, now: Moment<'d>) -> Poll<(Bound<'_, 'd, K, V, N, ()>, Phase)> {
        let Some(active) = self.timers.active() else {
            return Poll::Idle;
        };
        let Due { key, phase } = match Lane::poll::<_, true, _>(&mut active.heap, now.into()) {
            Poll::Idle => return Poll::Idle,
            Poll::Renewed => return Poll::Renewed,
            Poll::Expired(item) => item,
        };
        let (slot, _) = sealed::adopt(&mut self.rows.slots, key);
        Poll::Expired((Bound { slot, clock: () }, phase))
    }

    pub fn select(&mut self, key: K) -> Result<Pick<'_, 'd, K, V, N, E>, Insert<K>> {
        let entry = self.rows.entry(key)?;
        let clock = self.timers.link();
        Ok(match entry {
            map::Entry::Occupied(slot) => map::Entry::Occupied(Bound { slot, clock }),
            map::Entry::Vacant(slot) => map::Entry::Vacant(Bound { slot, clock }),
        })
    }

    pub fn occupied(&mut self, key: K) -> Option<Bound<'_, 'd, K, V, N, E>> {
        let slot = self.rows.occupied(key)?;
        Some(Bound {
            slot,
            clock: self.timers.link(),
        })
    }

    pub fn front(&mut self, lane: array::Index<N>) -> Option<Bound<'_, 'd, K, V, N, E>> {
        let slot = self.rows.front(lane)?;
        Some(Bound {
            slot,
            clock: self.timers.link(),
        })
    }

    pub fn scan(
        &mut self,
        indices: impl Iterator<Item = usize>,
    ) -> Option<Bound<'_, 'd, K, V, N, E>> {
        let slot = self.rows.scan(indices)?;
        Some(Bound {
            slot,
            clock: self.timers.link(),
        })
    }
}

impl<'a, 'd, K: manifold::Key, V, const N: usize, E: Clock<'d>> Free<'a, 'd, K, V, N, E> {
    pub fn insert(mut self, value: V, opened: Option<Moment<'d>>) -> Bound<'a, 'd, K, V, N, E> {
        let slot = self.slot.insert(value);
        if let Some(now) = opened
            && let Some(active) = self.clock.borrow_mut().active()
        {
            active.flush(now);
            active
                .pending
                .start((&slot).into(), Transition::AwaitingHead);
        }
        Bound {
            slot,
            clock: self.clock,
        }
    }
}

impl<'a, 'd, K: manifold::Key, V, const N: usize, E: Clock<'d>> Deref
    for Bound<'a, 'd, K, V, N, E>
{
    type Target = Slot<'a, K, V, N>;

    fn deref(&self) -> &Self::Target {
        &self.slot
    }
}

impl<'d, K: manifold::Key, V, const N: usize, E: Clock<'d>> Bound<'_, 'd, K, V, N, E> {
    pub fn get_mut(&mut self) -> &mut V {
        self.slot.get_mut()
    }

    pub fn move_to_back(&mut self, lane: array::Index<N>) {
        self.slot.move_to_back(lane);
    }

    pub fn idle(&mut self) {
        self.slot.idle();
    }

    pub fn transition(&mut self, step: Transition, now: Moment<'d>) {
        let Some(active) = self.clock.borrow_mut().active() else {
            return;
        };
        let index = (&self.slot).into();
        match active.pending.append(index, step) {
            Fit::Kept | Fit::Retired => return,
            Fit::Vacant(_) => {}
            Fit::Held => active.flush(now),
        }
        let entry = keyed::Table::entry(sealed::physical(&mut active.heap, index));
        Lane::apply(entry, &active.config, step, now);
    }

    pub fn disarm(&mut self) {
        if let Some(active) = self.clock.borrow_mut().active()
            && active.pending.cancel((&self.slot).into()).is_none()
        {
            sealed::cancel(&self.slot, &mut active.heap);
        }
    }

    pub fn remove(mut self) -> V {
        self.disarm();
        self.slot.remove()
    }

    pub fn retire(mut self) {
        self.disarm();
        self.slot.retire();
    }
}
