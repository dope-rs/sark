//! QUIC stream-credit ownership for HTTP/3 manifold sessions.

use std::num::NonZero;

use dope_quic::{
    conn::{
        scope,
        stream::{recv::credit, resident::Handle},
    },
    stream,
    wire::stream::Id,
};
use o3::{
    alloc,
    depot::capacity::Full,
    depot::map::{
        self,
        keyed::{Cells, Fixed, inline, ring},
    },
};

use crate::{
    link,
    manifold::{self, Credit, flow},
    stream::{FRONT, Keyed},
};

type Entry = Keyed<credit::Detached<false>>;
type Slot<'a> = inline::Occupied<'a, Entry, ring::Count<'a>>;

type Rows = Box<[Option<Entry>]>;
type Seats = Fixed<Option<Entry>, FRONT>;

/// Fixed, connection-lifetime bridge between QUIC's linear receive-credit
/// proofs and HTTP/3's byte-oriented parser progress.
pub(super) struct Ledger {
    entries: ring::Ring<Entry, Seats, Rows>,
}

struct Held<'a, 'scope, S> {
    entry: Slot<'a>,
    recv: &'a mut S,
    handle: Option<Handle<'scope>>,
}

impl<'d, 'scope, const ID: u8, B: stream::Retain<'d>, const TRACKED: usize>
    link::Accepted<'d, flow::Credit<'scope>, manifold::Error>
    for Held<'_, 'scope, scope::Access<'scope, 'd, ID, B, TRACKED>>
{
    fn recv(&mut self) -> Result<link::Receive<'d, flow::Credit<'scope>>, manifold::Error> {
        let row = self.entry.get();
        match flow::Credit::receive(self.recv, self.handle, row.id)? {
            link::Receive::Finished if !row.body.is_empty() => Ok(link::Receive::Covered),
            input => Ok(input),
        }
    }

    fn merge(&mut self, credit: flow::Credit<'scope>) -> Result<(), manifold::Error> {
        Ok(self.entry.get_mut().try_merge(credit.inner, self.recv)?)
    }

    fn release(self, bytes: NonZero<usize>) -> Result<(), manifold::Error> {
        Ok(Ledger::try_split(self.entry, bytes)?.release(self.recv)?)
    }
}

impl Entry {
    fn try_merge<'scope, const ID: u8, B: stream::Recv, const TRACKED: usize>(
        &mut self,
        incoming: credit::Credit<'scope>,
        recv: &mut scope::Access<'scope, '_, ID, B, TRACKED>,
    ) -> Result<(), Credit> {
        let held = self.body.len();
        match self.body.try_admit(incoming, recv) {
            Ok(merge) => {
                merge.commit(recv);
                Ok(())
            }
            Err(credit) => Err(Credit::Mismatch {
                stream_id: self.id,
                held,
                credit: credit.release_conn(recv).detach(recv),
            }),
        }
    }
}

impl Ledger {
    pub(super) fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: ring::Ring::new(Cells::try_fixed()?, inline::Table::try_new(plan)?),
        })
    }

    pub(super) fn has_debt(&self, id: Id) -> bool {
        self.entries.get(id).is_some_and(|row| !row.body.is_empty())
    }

    pub(super) fn try_hold<
        'a,
        'scope,
        'd,
        const ID: u8,
        B: stream::Retain<'d>,
        const TRACKED: usize,
    >(
        &'a mut self,
        id: Id,
        credit: credit::Credit<'scope>,
        recv: &'a mut scope::Access<'scope, 'd, ID, B, TRACKED>,
        handle: Option<Handle<'scope>>,
    ) -> Result<impl link::Accepted<'d, flow::Credit<'scope>, manifold::Error> + 'a, Credit> {
        let entry = match self.entries.entry(id) {
            Err(Full) => {
                return Err(Credit::Capacity {
                    stream_id: id,
                    credit: credit.release_conn(recv).detach(recv),
                });
            }
            Ok(map::Entry::Occupied(mut entry)) => {
                entry.get_mut().try_merge(credit, recv)?;
                entry
            }
            Ok(map::Entry::Vacant(entry)) => entry.insert(credit.release_conn(recv).detach(recv)),
        };
        Ok(Held {
            entry,
            recv,
            handle,
        })
    }

    pub(super) fn try_take(
        &mut self,
        id: Id,
        bytes: NonZero<usize>,
    ) -> Result<credit::Detached<false>, Credit> {
        let entry = self.entries.occupied(id).ok_or(Credit::Missing {
            stream_id: id,
            requested: bytes,
        })?;
        Self::try_split(entry, bytes)
    }

    fn try_split(
        mut entry: Slot<'_>,
        bytes: NonZero<usize>,
    ) -> Result<credit::Detached<false>, Credit> {
        let row = entry.get_mut();
        let held = row.body.len();
        if held == bytes.get() {
            return Ok(entry.into_inner().body);
        }
        row.body.take_prefix(bytes).ok_or(Credit::Insufficient {
            stream_id: row.id,
            requested: bytes,
            held,
        })
    }

    pub(super) fn remove(&mut self, id: Id) -> Option<credit::Detached<false>> {
        self.entries.remove(id).map(|entry| entry.body)
    }
}
