//! QUIC stream-credit ownership for HTTP/3 manifold sessions.

use std::num::NonZero;

use dope_quic::{
    conn::{scope, stream::recv::credit},
    stream,
    wire::stream::Id,
};
use o3::{
    alloc,
    depot::map::{
        self,
        keyed::{self, Cells, Fixed, inline, ring},
    },
};

use crate::{
    manifold::Credit,
    stream::{FRONT, Keyed},
};

type Entry = Keyed<credit::Detached<false>>;

type Rows = Box<[Option<Entry>]>;
type Seats = Fixed<Option<Entry>, FRONT>;

/// Fixed, connection-lifetime bridge between QUIC's linear receive-credit
/// proofs and HTTP/3's byte-oriented parser progress.
pub(super) struct Ledger {
    entries: ring::Ring<Entry, Seats, Rows>,
}

impl Ledger {
    pub(super) fn try_new(plan: map::Plan) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: ring::Ring::new(Cells::try_fixed()?, inline::Table::try_new(plan)?),
        })
    }

    pub(super) fn try_hold<'scope, 'd, const ID: u8, B: stream::Recv, const TRACKED: usize>(
        &mut self,
        id: Id,
        credit: credit::Credit<'scope>,
        recv: &mut scope::Access<'scope, 'd, ID, B, TRACKED>,
    ) -> Result<(), Credit> {
        match self.entries.entry(id) {
            Err(keyed::Full) => {
                return Err(Credit::Capacity {
                    stream_id: id,
                    credit: credit.release_conn(recv).detach(recv),
                });
            }
            Ok(map::Entry::Occupied(entry)) => {
                let entry = entry.detach();
                let held = entry.body.len();
                match entry.body.try_admit(credit, recv) {
                    Ok(merge) => merge.commit(recv),
                    Err(credit) => {
                        return Err(Credit::Mismatch {
                            stream_id: id,
                            held,
                            credit: credit.release_conn(recv).detach(recv),
                        });
                    }
                }
            }
            Ok(map::Entry::Vacant(entry)) => {
                entry.insert(credit.release_conn(recv).detach(recv));
            }
        }
        Ok(())
    }

    pub(super) fn try_take(
        &mut self,
        id: Id,
        bytes: NonZero<usize>,
    ) -> Result<credit::Detached<false>, Credit> {
        let mut entry = self.entries.occupied(id).ok_or(Credit::Missing {
            stream_id: id,
            requested: bytes,
        })?;
        let held = entry.get().body.len();
        let credit = entry
            .get_mut()
            .body
            .take_prefix(bytes)
            .ok_or(Credit::Insufficient {
                stream_id: id,
                requested: bytes,
                held,
            })?;
        if entry.get().body.is_empty() {
            entry.into_inner();
        }
        Ok(credit)
    }

    pub(super) fn remove(&mut self, id: Id) -> Option<credit::Detached<false>> {
        self.entries.remove(id).map(|entry| entry.body)
    }
}
