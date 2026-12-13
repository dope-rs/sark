use dope_core::driver::schedule::clock;
use o3::{
    alloc,
    depot::{
        capacity::Count,
        heap,
        index::set,
        queue::{indexed::lanes, pool},
    },
};

use crate::{
    deadline::{Book as _, Exact},
    manifold::{
        self,
        schedule::{Block, Records, Runtime, policy::Policy, runtime},
    },
};

#[derive(Debug)]
pub enum Build {
    Storage(alloc::Error),
    Deadlines(heap::Error),
}

type Timers<'d, K> = Exact<K, clock::Deadline<'d>>;
type Open<'a, 'd, K, V, B, const N: usize, T, U, Tag, const M: usize> =
    Seats<'d, K, V, B, N, pool::Paired<'a, T, U, Tag, M>>;
type Join<S, T> = Result<T, (S, alloc::Error)>;

pub struct Seats<'d, K: manifold::Key, V, B: Block, const N: usize, S> {
    rows: Runtime<K, V, B, N, (), S>,
    timers: Timers<'d, K>,
}

impl<'a, 'd, K: manifold::Key, V, B: Block, const N: usize, Tag, const M: usize>
    Seats<'d, K, V, B, N, &'a set::State<Tag, usize, M>>
{
    pub fn try_new(issuer: lanes::Issuer<'a, Tag, M>) -> Result<Self, Build> {
        let count = issuer.capacity();
        let slots = issuer.try_table().map_err(Build::Storage)?;
        let timers = Exact::try_new(count).map_err(Build::Deadlines)?;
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
    fn new(slots: lanes::Table<K, V, N, S>, timers: Timers<'d, K>, policy: Policy) -> Self {
        Self {
            rows: runtime::bind(Records { slots, limit: () }, policy),
            timers,
        }
    }

    pub fn rows(&self) -> &Runtime<K, V, B, N, (), S> {
        &self.rows
    }

    pub fn deadline(&self) -> Option<clock::Deadline<'d>> {
        Some(self.timers.peek()?.1.at)
    }

    pub fn split(&mut self) -> (&mut Runtime<K, V, B, N, (), S>, &mut Timers<'d, K>) {
        (&mut self.rows, &mut self.timers)
    }
}
