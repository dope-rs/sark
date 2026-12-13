use core::{marker, num::NonZero};

use o3::{
    alloc,
    base::num::bounded,
    depot::{
        capacity::Full,
        map::{
            self,
            keyed::{
                Cells, Fixed, inline,
                pool::{self, Owner as _, Pool, fifo::Queued},
                spool,
            },
        },
        queue::links,
    },
};
use sark_core::http::field;
use sark_core::manifold::stream::{Boundary, FRONT};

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
pub mod record;
pub(crate) mod states;

pub(in crate::conn) enum Admission<'s, 'h, R: Initial> {
    Active(states::Transition<'s>),
    Past(Past),
    Open(Vacant<'s, R>, Peer<'h, R>),
    Full(Peer<'h, R>),
}

struct Counts {
    client: usize,
    server: usize,
}

type Rows = pool::Sided<Queued<Row, record::Mark>, Counts>;

type Seat = Option<spool::Tie<stream::Nonzero>>;

type Front = Fixed<Seat, FRONT>;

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

fn mint(id: stream::Nonzero, slot: NonZero<u32>) -> crate::Key {
    id.key(bounded::raw::U32::from_one(slot))
}

impl<R: Initial> Store<R> {
    fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        let side = Counts {
            client: 0,
            server: 0,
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

    pub fn get(&self, id: stream::Id) -> Option<(crate::Key, &Active)> {
        self.find(id.nonzero()?)
    }

    pub(crate) fn find(&self, id: stream::Nonzero) -> Option<(crate::Key, &Active)> {
        let row = self.table.get(id)?;
        Some((row.key, &row.active))
    }

    pub fn record_at(&self, key: crate::Key) -> Option<&Active> {
        match self
            .table
            .pool()
            .lodged(links::Index::from(key).position())?
        {
            map::Entry::Occupied(row) => {
                let row = row.get();
                (row.key == key).then_some(&row.active)
            }
            map::Entry::Vacant(_) => None,
        }
    }

    fn held(&mut self, key: crate::Key) -> Option<Held<'_>> {
        let held = self.table.held(links::Index::from(key).position())?;
        (held.get().key == key).then_some(held)
    }

    pub(crate) fn active_mut(&mut self, key: crate::Key) -> Option<&mut Active> {
        Some(&mut self.held(key)?.detach().active)
    }

    pub fn capacity(&self) -> usize {
        self.table.pool().limit()
    }

    pub fn active_len(&self) -> usize {
        let counts = &self.table.pool().side;
        counts.client + counts.server
    }

    pub(crate) fn local_len(&self) -> usize {
        let counts = &self.table.pool().side;
        match Endpoint::of::<R>() {
            Endpoint::Client => counts.client,
            Endpoint::Server => counts.server,
        }
    }

    pub(crate) fn has_owner(&self, key: crate::Key) -> bool {
        match self.table.pool().lodged(links::Index::from(key).position()) {
            Some(map::Entry::Occupied(row)) => row.get().key == key,
            Some(map::Entry::Vacant((row, _))) => {
                let row = row.get();
                row.key == key && row.active.is_held()
            }
            None => false,
        }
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
    ) -> Result<crate::Key, conn::Error> {
        let proof = next.id();
        let id = proof.get();
        let full = conn::Admission::Full {
            stream: id,
            used: self.table.pool().pool.len(),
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
        let method = headers::encode(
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
        *held.split().1.local::<Response>() += 1;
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
    ) -> crate::Key {
        let key = mint(self.free.key(), self.free.slot());
        let mut held = self
            .free
            .insert(Row::new(key, stream, send, recv, left, end));
        *held.split().1.peer::<R>() += 1;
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
            Ok(map::Entry::Occupied(row)) => return Self::Active(states::Transition::from(row)),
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
        let counts = &free.pool().side;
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
