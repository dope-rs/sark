use core::marker;

use o3::{
    alloc,
    base::num::bounded,
    depot::{
        arena::slab,
        map::{self, flat},
        queue::indexed::keyed,
    },
};

use crate::{
    conn::{
        self,
        registry::{
            history::{History, Past, Peer},
            record::{Active, Row},
        },
    },
    stream,
};

pub(crate) mod history;
pub(crate) mod raw;
pub mod record;

pub(in crate::conn) enum Send {}

pub(crate) enum Lookup<'a> {
    Active(stream::Key, &'a mut Active),
    Class(Past),
}

pub(in crate::conn) enum Admission<'s, 'h, R: crate::Role> {
    Active(raw::Transition<'s>),
    Past(Past),
    Open(Vacant<'s>, Peer<'h, R>),
    Full(Peer<'h, R>),
    Exhausted(stream::Id),
}

pub(crate) struct Vacant<'a> {
    id: stream::Nonzero,
    index: map::Vacancy<&'a mut flat::Table<stream::Key>, u64>,
    slot: slab::raw::Vacant<'a, Row>,
    count: &'a mut usize,
}

struct Counts<R> {
    role: marker::PhantomData<R>,
    local: usize,
    peer: usize,
}

impl<R: crate::Role> Counts<R> {
    fn for_id(&mut self, id: stream::Id) -> &mut usize {
        if History::<R>::is_local(id) {
            &mut self.local
        } else {
            &mut self.peer
        }
    }
}

pub struct Store<R: crate::Role> {
    by_id: flat::Table<stream::Key>,
    streams: slab::Store<Row>,
    counts: Counts<R>,
}

impl<R: crate::Role> Store<R> {
    fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            by_id: flat::Table::try_new(plan)?,
            streams: slab::Store::try_new(plan.capacity())?,
            counts: Counts {
                role: marker::PhantomData,
                local: 0,
                peer: 0,
            },
        })
    }

    pub(in crate::conn) fn key(&self, id: stream::Nonzero) -> Option<stream::Key> {
        self.by_id
            .get(u64::from(id.get().into_u32()), |key| key.id == id)
            .copied()
    }

    pub(crate) fn vacant(
        &mut self,
        nonzero: stream::Nonzero,
    ) -> Result<Vacant<'_>, conn::Admission> {
        use map::Entry;

        let id = nonzero.get();
        let full = conn::Admission::Full {
            stream: id,
            used: self.streams.len(),
            limit: self.streams.capacity(),
        };
        let index = match self
            .by_id
            .try_entry(u64::from(id.into_u32()), |key| key.id() == id)
        {
            Some(Entry::Vacant(entry)) => entry,
            Some(Entry::Occupied(_)) => return Err(conn::Admission::Duplicate(id)),
            None => return Err(full),
        };
        let slot = slab::raw::Vacant::try_new(&mut self.streams).map_err(|error| match error {
            slab::Vacancy::Full => full,
            slab::Vacancy::IdentityExhausted => conn::Admission::IdentityExhausted(id),
        })?;
        Ok(Vacant {
            id: nonzero,
            index,
            slot,
            count: self.counts.for_id(id),
        })
    }

    pub(crate) fn lookup<'a>(
        &'a mut self,
        history: &History<R>,
        proof: stream::Nonzero,
    ) -> Lookup<'a> {
        let Some(key) = self.key(proof) else {
            return Lookup::Class(history.classify(proof));
        };
        let Some(row) = Row::occupied(&mut self.streams, key) else {
            return Lookup::Class(history.classify(proof));
        };
        match row.into_mut().state.active_mut() {
            Some(active) => Lookup::Active(key, active),
            None => Lookup::Class(Past::Closed),
        }
    }

    pub fn get(&self, id: stream::Id) -> Option<(stream::Key, &Active)> {
        self.find(id.nonzero()?)
    }

    pub(crate) fn find(&self, id: stream::Nonzero) -> Option<(stream::Key, &Active)> {
        let key = self.key(id)?;
        Some((key, self.record_at(key)?))
    }

    pub fn record_at(&self, key: stream::Key) -> Option<&Active> {
        self.slot(key)?.state.active()
    }

    pub(crate) fn active_mut(&mut self, key: stream::Key) -> Option<&mut Active> {
        Row::occupied(&mut self.streams, key)?
            .into_mut()
            .state
            .active_mut()
    }

    pub fn capacity(&self) -> usize {
        self.streams.capacity()
    }

    pub fn active_len(&self) -> usize {
        self.counts.local + self.counts.peer
    }

    pub(crate) fn local_len(&self) -> usize {
        self.counts.local
    }

    pub(crate) fn has_owner(&self, key: stream::Key) -> bool {
        self.slot(key)
            .is_some_and(|row| !matches!(row.state, record::State::Reset(_, record::Closed::None)))
    }

    pub(crate) fn release(&mut self, key: stream::Key, notice: record::Notice) {
        if let Some(slot) = Row::occupied(&mut self.streams, key) {
            record::Release::Event(notice).apply(slot);
        }
    }

    fn slot(&self, key: stream::Key) -> Option<&Row> {
        let row = self.streams.value_at(key.slot.get())?;
        (row.key == key).then_some(row)
    }
}

impl Vacant<'_> {
    pub(crate) fn key(&self) -> stream::Key {
        stream::Key {
            id: self.id,
            slot: bounded::raw::U32::from_one(self.slot.index().position()),
        }
    }

    pub(crate) fn insert(
        self,
        stream: stream::Lifecycle,
        send: u32,
        recv: u32,
        left: u64,
        end: bool,
    ) -> stream::Key {
        let key = self.key();
        Row::insert(self.slot, key, stream, send, recv, left, end);
        self.index.insert(key);
        *self.count += 1;
        key
    }
}

impl<'s, 'h, R: crate::Role> Admission<'s, 'h, R> {
    pub(crate) fn new(
        store: &'s mut Store<R>,
        wakes: &'s mut keyed::Fifo<stream::Key, Send>,
        history: &'h mut History<R>,
        proof: stream::Nonzero,
        limit: usize,
    ) -> Self {
        let id = proof.get();
        let index = match store
            .by_id
            .try_entry(u64::from(id.into_u32()), |key| key.id() == id)
        {
            Some(map::Entry::Occupied(index)) => {
                return match raw::Transition::found(
                    index,
                    &mut store.streams,
                    &mut store.counts,
                    wakes,
                    history,
                ) {
                    Ok(row) => Self::Active(row),
                    Err(past) => Self::Past(past),
                };
            }
            Some(map::Entry::Vacant(entry)) => Some(entry),
            None => None,
        };
        let peer = match history.peer(proof) {
            Ok(peer) => peer,
            Err(past) => return Self::Past(past),
        };
        let Some(index) = index else {
            return Self::Full(peer);
        };
        let count = &mut store.counts.peer;
        if *count >= limit {
            return Self::Full(peer);
        }
        match slab::raw::Vacant::try_new(&mut store.streams) {
            Ok(slot) => Self::Open(
                Vacant {
                    id: proof,
                    index,
                    slot,
                    count,
                },
                peer,
            ),
            Err(slab::Vacancy::Full) => Self::Full(peer),
            Err(slab::Vacancy::IdentityExhausted) => Self::Exhausted(id),
        }
    }
}
