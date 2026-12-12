use crate::{
    conn::io::{replies::Pending, write::plan::Plan},
    frame::ErrorCode,
    manifold::{
        Phase,
        encoder::pending::Initial,
        requests::{self, Error, Tag},
        server::{self, lane},
    },
};
use dope_quic::{stream::release, wire::stream};
use o3::{
    alloc,
    depot::{
        arena::slab::key,
        array::Index,
        capacity,
        map::{self, keyed::exact::phase},
        queue::indexed::lanes::entry,
    },
};
use sark_core::{
    body::credit::{self, Discard},
    duplex,
    life::{self, Outcome},
    manifold::schedule::{Block, Insert, LANES, Runtime, Wait, WorkClass},
};
use sark_http::payload::response::{Method, dispatch::chunk::Chunk, status::Code};
use std::{marker::PhantomData, pin::Pin, ptr};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::manifold) enum Pressure {}

impl Block for Pressure {
    fn wait(self) -> Wait {
        match self {}
    }
}

impl Pressure {
    pub(in crate::manifold::server::raw) const fn lane<const WAIT: bool>() -> Index<LANES> {
        WorkClass::Control.blocked_lane(if WAIT { Some(Wait::Egress) } else { None })
    }
}

pub(in crate::manifold) struct Entries<
    'd,
    A: server::raw::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    pub(in crate::manifold::server::raw::occupied) rows:
        Runtime<key::Handle<Tag>, Slot<'d, A, M, ID>, Pressure>,
}

pub(in crate::manifold::server::raw) struct Row<
    'a,
    'd,
    A: server::raw::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
>(entry::raw::Slot<'a, key::Handle<Tag>, Slot<'d, A, M, ID>, LANES, phase::Occupied>);

impl<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8>
    Row<'_, 'd, A, M, ID>
{
    pub(in crate::manifold::server::raw) fn idle(&mut self) {
        self.0.idle();
    }

    pub(in crate::manifold::server::raw) fn queue<const WAIT: bool, const ROTATE: bool>(&mut self) {
        let lane = Pressure::lane::<WAIT>();
        if ROTATE || self.0.lane() != Some(lane) {
            self.0.move_to_back(lane);
        }
    }

    pub(in crate::manifold::server::raw) fn wake_if_idle(mut self) {
        if self.0.lane().is_none() {
            self.0.move_to_back(Pressure::lane::<false>());
        }
    }

    pub(in crate::manifold::server::raw) fn retire(self) {
        self.0.retire();
    }
}

impl<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8>
    Entries<'d, A, M, ID>
{
    pub(super) fn try_new(rows: map::Plan, limit: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            rows: Runtime::try_bounded(rows, limit)?,
        })
    }

    pub(in crate::manifold) fn stopped(
        &mut self,
        owner: requests::Identity,
    ) -> Result<requests::Id, ErrorCode> {
        Ok(self.insert::<true>(owner)?.id())
    }

    fn insert<const STOPPED: bool>(
        &mut self,
        identity: requests::Identity,
    ) -> Result<server::raw::Occupied<'_, 'd, A, M, ID>, ErrorCode> {
        let key = identity.entry().ok_or(ErrorCode::Internal)?;
        let vacant = self.rows.try_vacant(key).map_err(|refusal| match refusal {
            Insert::Full { .. } => ErrorCode::ExcessiveLoad,
            Insert::Occupied { .. } | Insert::Excluded { .. } => ErrorCode::Internal,
        })?;
        let mut row = vacant.insert(Slot {
            identity,
            finished: false,
            method: Method::Other,
            entry: if STOPPED {
                server::raw::Entry::Stopped
            } else {
                server::raw::Entry::Reserved
            },
        });
        let slot = row.as_mut_ptr().as_ptr();
        Ok(server::raw::Occupied {
            row: Row(row),
            key,
            slot,
        })
    }

    fn at(&mut self, index: usize) -> Option<server::raw::Occupied<'_, 'd, A, M, ID>> {
        let mut row = self.rows.entry_at_mut(index)?.into_inner();
        let (key, slot) = (row.key(), row.as_mut_ptr().as_ptr());
        Some(server::raw::Occupied {
            row: Row(row),
            key,
            slot,
        })
    }

    pub(in crate::manifold) fn reserve(
        &mut self,
        owner: requests::Identity,
    ) -> Result<Reserved<'_, 'd, A, M, ID>, ErrorCode> {
        Ok(Reserved {
            entry: self.insert::<false>(owner)?,
        })
    }

    pub(in crate::manifold) fn resolve(
        &mut self,
        owner: Option<requests::Identity>,
        finished: bool,
    ) -> Option<server::raw::Occupied<'_, 'd, A, M, ID>> {
        let key = owner?.entry()?;
        let mut row = self.rows.entry(key)?.into_inner();
        let slot = row.as_mut_ptr().as_ptr();
        let mut entry = server::raw::Occupied {
            row: Row(row),
            key,
            slot,
        };
        if finished {
            entry.finished = true;
        }
        Some(entry)
    }

    pub(in crate::manifold) fn contains(&self, owner: requests::Identity) -> bool {
        owner.entry().is_some_and(|key| self.rows.contains(key))
    }

    pub(in crate::manifold) fn phase(&self, owner: requests::Identity) -> Phase {
        match owner.entry().and_then(|key| self.rows.get(key)) {
            Some(slot) if slot.identity == owner => slot.entry.phase(),
            _ => Phase::Missing,
        }
    }

    pub(in crate::manifold) fn reserved(&self) -> impl Iterator<Item = requests::Identity> + '_ {
        use server::raw::Entry;
        self.rows
            .values()
            .filter_map(|slot| matches!(&slot.entry, Entry::Reserved).then_some(slot.identity))
    }

    pub(in crate::manifold) fn try_id(&self, key: key::Handle<Tag>) -> Option<requests::Id> {
        use requests::Id;
        Some(Id::from_entry(self.rows.get(key)?.identity, key))
    }

    pub(in crate::manifold) fn entry(
        &mut self,
        id: requests::Id,
    ) -> Result<server::raw::Occupied<'_, 'd, A, M, ID>, Error> {
        let key = id.entry();
        let mut row = self.rows.entry(key).ok_or(Error::Lookup)?.into_inner();
        let slot = row.as_mut_ptr().as_ptr();
        if unsafe { ptr::addr_of!((*slot).identity).read() } != id.identity() {
            return Err(Error::Identity);
        }
        Ok(server::raw::Occupied {
            row: Row(row),
            key,
            slot,
        })
    }

    pub(in crate::manifold::server::raw) fn front<const WAIT: bool>(
        &mut self,
    ) -> Option<server::raw::Occupied<'_, 'd, A, M, ID>> {
        let mut row = self.rows.front(Pressure::lane::<WAIT>())?;
        let (key, slot) = (row.key(), row.as_mut_ptr().as_ptr());
        Some(server::raw::Occupied {
            row: Row(row),
            key,
            slot,
        })
    }

    pub(in crate::manifold) fn resume(&mut self) {
        if let Some(mut row) = self.rows.front(Pressure::lane::<true>()) {
            row.move_to_back(Pressure::lane::<false>());
        }
    }

    pub(in crate::manifold) fn is_empty<const WAIT: bool>(&self) -> bool {
        self.rows.is_vacant(Pressure::lane::<WAIT>())
    }

    /// Removes every resident entry through its canonical queue membership,
    /// reporting the roots that survived the exhaustive sweep.
    pub(super) fn drain<C: Copy, O, G: credit::Origin>(
        mut self,
        ledger: &mut credit::raw::Ledger<'_, G>,
        mut app: Pin<&mut A>,
        life: &mut O,
        handle: C,
    ) -> Residual
    where
        O: life::Mode<C, stream::Id, Retention = M>,
    {
        use server::raw::Entry;
        for index in 0..self.rows.capacity() {
            let Some(mut slot) = self.at(index) else {
                continue;
            };
            slot.idle();
            let id = slot.id();
            let flow = {
                use life::exchange::Id;
                Id::new(handle, id.stream_id())
            };
            let place = ptr::from_mut(&mut slot.entry);
            match unsafe { &mut *place } {
                Entry::Stopped => {
                    slot.remove::<false>();
                    continue;
                }
                Entry::Reserved | Entry::Responding(_) | Entry::Finishing => {}
                Entry::Incoming(input) => {
                    let loan = unsafe { ledger.bind_mut(input) };
                    unsafe { server::raw::stop(place) };
                    let release = A::release(unsafe { loan.into_slot() });
                    if let Discard::Rejected { release, error } =
                        release.try_discard(ledger, life.body(flow))
                    {
                        life.diagnostic(&error);
                        release.discard(life.body(flow));
                    }
                }
                Entry::Duplex(state) => {
                    drop(unsafe { server::raw::take_slot(place, state) });
                }
                _ => drop(unsafe { Entry::release(place, app.as_mut(), life, flow) }),
            }
            slot.remove::<false>();
            flow.retire(life, Outcome::Cancelled);
        }
        Residual {
            entries: self.rows.len(),
            ready: usize::from(self.rows.has_work()),
        }
    }
}

/// Exact roots that survived one exhaustive drain of the resident table.
pub(super) struct Residual {
    pub(super) entries: usize,
    pub(super) ready: usize,
}

type RequestEntry<'d, A, M, const ID: u8> = server::raw::Entry<
    <A as server::raw::Application<'d, ID>>::Incoming,
    Code,
    server::raw::Duplex<'d, <A as duplex::Application<'d>>::Duplex>,
    <A as server::raw::Application<'d, ID>>::Task,
    Pending<'d, Initial<M>>,
    Plan<Chunk<'d>>,
>;

pub struct Slot<'d, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8> {
    pub(in crate::manifold::server::raw) identity: requests::Identity,
    pub(in crate::manifold::server::raw) finished: bool,
    pub(in crate::manifold::server::raw) method: Method,
    pub(in crate::manifold) entry: RequestEntry<'d, A, M, ID>,
}

#[repr(C)]
pub(in crate::manifold::server::raw) struct Payload<T, U = ()> {
    tag: u8,
    pub(in crate::manifold::server::raw) value: T,
    pub(in crate::manifold::server::raw) other: U,
}

#[repr(transparent)]
pub(in crate::manifold) struct Reserved<
    'a,
    'd,
    A: server::raw::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
> {
    pub(in crate::manifold::server::raw) entry: server::raw::Occupied<'a, 'd, A, M, ID>,
}

impl<'a, 'd, A: server::raw::Application<'d, ID>, M: release::Mode, const ID: u8>
    Reserved<'a, 'd, A, M, ID>
{
    pub(in crate::manifold) fn id(&self) -> requests::Id {
        self.entry.id()
    }

    pub(in crate::manifold) fn input<X, O: credit::Origin>(
        self,
        _: &credit::raw::Ledger<'_, O>,
    ) -> server::raw::Input<'a, 'd, X, O, ID, true>
    where
        X: lane::Plan<'d, ID, App = A, Retention = M>,
    {
        server::raw::Input {
            slot: self.entry.slot,
            live: self.entry,
            origin: PhantomData,
        }
    }
}
