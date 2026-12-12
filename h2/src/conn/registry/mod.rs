use core::{marker, num::NonZero};

use o3::{
    alloc,
    base::num::bounded,
    depot::{
        map::{
            self,
            keyed::{
                Cells, Fixed, Full, Slab, inline,
                pool::{self, Pool},
                spool,
            },
        },
        queue::{indexed::keyed, links},
    },
};
use sark_core::manifold::stream::Boundary;
use sark_http::field;

use crate::block::{Initial, Response};
use crate::{
    Endpoint,
    conn::{
        self, config,
        outputs::{self, headers},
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

pub(in crate::conn) enum Admission<'s, 'h, R: Initial> {
    Active(raw::Transition<'s>),
    Past(Past),
    Open(Vacant<'s, R>, Peer<'h, R>),
    Full(Peer<'h, R>),
}

struct Counts {
    client: usize,
    server: usize,
}

struct Side {
    counts: Counts,
    wakes: keyed::Fifo<stream::Key, Send>,
}

type Rows = pool::Sided<Slab<Row, (), 1, true, record::Mark>, Side>;

type Seat = Option<spool::Tie<stream::Nonzero>>;

type Front = Fixed<Seat, { stream::FRONT }>;

type Table = spool::Spool<Rows, stream::Nonzero, Front, Box<[Seat]>>;

type Held<'a> = pool::Held<'a, Table>;

pub(crate) struct Vacant<'a, R> {
    free: spool::Vacant<'a, Rows, stream::Nonzero, Front, Box<[Seat]>>,
    role: marker::PhantomData<R>,
}

impl Counts {
    fn for_id(&mut self, id: stream::Id) -> &mut usize {
        if id.is_client() {
            &mut self.client
        } else {
            &mut self.server
        }
    }

    fn local<R: Initial>(&mut self) -> &mut usize {
        match Endpoint::of::<R>() {
            Endpoint::Client => &mut self.client,
            Endpoint::Server => &mut self.server,
        }
    }

    fn peer<R: Initial>(&mut self) -> &mut usize {
        match Endpoint::of::<R>() {
            Endpoint::Client => &mut self.server,
            Endpoint::Server => &mut self.client,
        }
    }
}

pub struct Store<R: Initial> {
    table: Table,
    role: marker::PhantomData<R>,
}

fn mint(id: stream::Nonzero, slot: NonZero<u32>) -> stream::Key {
    stream::Key {
        id,
        slot: bounded::raw::U32::from_one(slot),
    }
}

impl<R: Initial> Store<R> {
    fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        let side = Side {
            counts: Counts {
                client: 0,
                server: 0,
            },
            wakes: keyed::Fifo::new(),
        };
        Ok(Self {
            table: spool::Spool::new(
                pool::Sided::try_new(plan, side)?,
                Cells::try_fixed()?,
                inline::Table::try_new(plan)?,
            ),
            role: marker::PhantomData,
        })
    }

    pub(in crate::conn) fn key(&self, id: stream::Nonzero) -> Option<stream::Key> {
        Some(mint(id, self.table.slot(id)?))
    }

    pub(crate) fn lookup<'a>(
        &'a mut self,
        history: &History<R>,
        proof: stream::Nonzero,
    ) -> Lookup<'a> {
        let Some(row) = self.table.occupied(proof) else {
            return Lookup::Class(history.classify(proof));
        };
        let key = mint(proof, row.slot());
        match row.detach().state.active_mut() {
            Some(active) => Lookup::Active(key, active),
            None => Lookup::Class(Past::Closed),
        }
    }

    pub fn get(&self, id: stream::Id) -> Option<(stream::Key, &Active)> {
        self.find(id.nonzero()?)
    }

    pub(crate) fn find(&self, id: stream::Nonzero) -> Option<(stream::Key, &Active)> {
        let row = self.table.get(id)?;
        Some((row.key, row.state.active()?))
    }

    pub fn record_at(&self, key: stream::Key) -> Option<&Active> {
        match self.table.pool().lodged(links::Index::from(key).position())? {
            map::Entry::Occupied(row) => {
                let row = row.get();
                if row.key == key {
                    row.state.active()
                } else {
                    None
                }
            }
            map::Entry::Vacant(_) => None,
        }
    }

    pub(crate) fn active_mut(&mut self, key: stream::Key) -> Option<&mut Active> {
        let row = self
            .table
            .held(links::Index::from(key).position())?
            .detach();
        if row.key == key {
            row.state.active_mut()
        } else {
            None
        }
    }

    pub fn capacity(&self) -> usize {
        self.table.pool().limit()
    }

    pub fn active_len(&self) -> usize {
        let counts = &self.table.pool().side.counts;
        counts.client + counts.server
    }

    pub(crate) fn local_len(&self) -> usize {
        let counts = &self.table.pool().side.counts;
        match Endpoint::of::<R>() {
            Endpoint::Client => counts.client,
            Endpoint::Server => counts.server,
        }
    }

    pub(crate) fn has_owner(&self, key: stream::Key) -> bool {
        match self.table.pool().lodged(links::Index::from(key).position()) {
            Some(map::Entry::Occupied(row)) => {
                let row = row.get();
                row.key == key && !matches!(row.state, record::State::Reset(_, None))
            }
            Some(map::Entry::Vacant((row, _))) => row.get().key == key,
            None => false,
        }
    }

    pub(crate) fn release(&mut self, key: stream::Key, notice: record::Notice) {
        record::Release::Event(notice).apply(&mut self.table, key);
    }
}

impl Store<Response> {
    pub(in crate::conn) fn open_local(
        &mut self,
        next: stream::Next<'_>,
        egress: &mut outputs::Egress<'_>,
        peer: &config::Settings,
        recv: u32,
        source: impl field::Source,
        boundary: Boundary,
    ) -> Result<stream::Key, conn::Error> {
        let proof = next.id();
        let id = proof.get();
        let full = conn::Admission::Full {
            stream: id,
            used: self.table.pool().pool.rows().len(),
            limit: self.table.pool().limit(),
        };
        let free = match self.table.entry(proof) {
            Ok(map::Entry::Vacant(free)) => free,
            Ok(map::Entry::Occupied(_)) => {
                return Err(conn::Error::Admission(conn::Admission::Duplicate(id)));
            }
            Err(Full) => return Err(conn::Error::Admission(full)),
        };
        let key = mint(proof, free.slot());
        let method = headers::raw::encode(
            &mut egress.headers,
            &mut egress.outbound,
            key,
            source,
            boundary,
            peer,
        )?;
        let mut held = free.insert(Row::new(
            key,
            stream::Lifecycle::open_local(boundary, method),
            peer.initial_window_size,
            recv,
            0,
            false,
        ));
        *held.split().1.counts.local::<Response>() += 1;
        next.commit();
        Ok(key)
    }
}

impl<R: Initial> Vacant<'_, R> {
    pub(crate) fn insert(
        self,
        stream: stream::Lifecycle,
        send: u32,
        recv: u32,
        left: u64,
        end: bool,
    ) -> stream::Key {
        let key = mint(self.free.key(), self.free.slot());
        let mut held = self
            .free
            .insert(Row::new(key, stream, send, recv, left, end));
        *held.split().1.counts.peer::<R>() += 1;
        key
    }
}

impl<'s, 'h, R: Initial> Admission<'s, 'h, R> {
    pub(crate) fn new(
        store: &'s mut Store<R>,
        history: &'h mut History<R>,
        proof: stream::Nonzero,
        limit: usize,
    ) -> Self {
        let free = match store.table.entry(proof) {
            Ok(map::Entry::Occupied(row)) => {
                return match raw::Transition::found(row) {
                    Ok(row) => Self::Active(row),
                    Err(past) => Self::Past(past),
                };
            }
            Ok(map::Entry::Vacant(free)) => Some(free),
            Err(Full) => None,
        };
        let peer = match history.peer(proof) {
            Ok(peer) => peer,
            Err(past) => return Self::Past(past),
        };
        let Some(free) = free else {
            return Self::Full(peer);
        };
        let counts = &free.pool().side.counts;
        let open = match Endpoint::of::<R>() {
            Endpoint::Client => counts.server,
            Endpoint::Server => counts.client,
        };
        if open >= limit {
            return Self::Full(peer);
        }
        let free = Vacant {
            free,
            role: marker::PhantomData,
        };
        Self::Open(free, peer)
    }
}
