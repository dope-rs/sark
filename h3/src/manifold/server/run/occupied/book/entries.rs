use crate::{
    conn::io::{replies::Pending, write::plan::Plan},
    frame::ErrorCode,
    manifold::{
        Phase,
        encoder::pending::Initial,
        requests::{self, Error, Tag},
        server::{rotation, run},
    },
};
use dope_quic::{stream::release, wire::stream};
use o3::{
    alloc,
    depot::{arena::slab::key, capacity, map},
};
use sark_core::{
    body::credit::{self, Discard},
    duplex,
    life::{self, Outcome},
    manifold::schedule::{Insert, Records},
};
use sark_http::payload::response::{Method, dispatch::chunk::Chunk, status::Code};
use std::{ops::ControlFlow, pin::Pin};

pub(in crate::manifold) struct Entries<
    'd,
    A: run::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
    O: credit::Origin,
> {
    rows: Records<key::Handle<Tag>, Slot<'d, A, M, ID, O>, { super::LANES }, capacity::Count>,
}

impl<'d, A: run::Application<'d, ID>, M: release::Mode, const ID: u8, O: credit::Origin>
    Entries<'d, A, M, ID, O>
{
    pub(super) fn try_new(rows: map::Plan, limit: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            rows: Records::try_new(rows, limit)?,
        })
    }

    pub(in crate::manifold) fn admit(
        &mut self,
        id: Option<requests::Id>,
        rotation: &impl rotation::State<'d>,
    ) -> Result<ControlFlow<bool, requests::Id>, ErrorCode> {
        let fresh = match id {
            Some(id) => match self.rows.entry(id.entry()) {
                Ok(map::Entry::Occupied(row)) => {
                    return Ok(ControlFlow::Break(row.get().finished));
                }
                Ok(map::Entry::Vacant(row)) => Ok((id, row)),
                Err(error) => Err(refusal(error)),
            },
            None => Err(ErrorCode::Internal),
        };
        if let Err(rotation::Admission::Draining { .. }) = rotation.accepting() {
            return Err(ErrorCode::RequestRejected);
        }
        let (id, row) = fresh?;
        row.insert(Slot::new::<false>(id));
        Ok(ControlFlow::Continue(id))
    }

    pub(in crate::manifold) fn reserve(
        &mut self,
        id: Option<requests::Id>,
    ) -> Result<run::Occupied<'_, 'd, A, M, ID, O>, ErrorCode> {
        let id = id.ok_or(ErrorCode::Internal)?;
        let row = self.rows.try_vacant(id.entry()).map_err(refusal)?;
        Ok(run::Occupied::from(row.insert(Slot::new::<true>(id))))
    }

    pub(in crate::manifold) fn selected(
        &mut self,
        key: key::Handle<Tag>,
    ) -> Option<run::Occupied<'_, 'd, A, M, ID, O>> {
        self.rows.occupied(key).map(run::Occupied::from)
    }

    pub(in crate::manifold) fn resolve(
        &mut self,
        owner: Option<requests::Identity>,
        finished: bool,
    ) -> Option<run::Occupied<'_, 'd, A, M, ID, O>> {
        let mut entry = self.selected(owner?.entry()?)?;
        if finished {
            entry.finished = true;
        }
        Some(entry)
    }

    pub(in crate::manifold) fn phase(&self, owner: requests::Identity) -> Phase {
        match owner.entry().and_then(|key| self.rows.get(key)) {
            Some(slot) if slot.identity == owner => slot.entry.phase(),
            _ => Phase::Missing,
        }
    }

    pub(in crate::manifold) fn reserved(&self) -> impl Iterator<Item = requests::Identity> + '_ {
        use run::Entry;
        self.rows
            .values()
            .filter_map(|slot| matches!(&slot.entry, Entry::Reserved).then_some(slot.identity))
    }

    pub(in crate::manifold) fn entry(
        &mut self,
        id: requests::Id,
    ) -> Result<run::Occupied<'_, 'd, A, M, ID, O>, Error> {
        let selected = self.selected(id.entry()).ok_or(Error::Lookup)?;
        if selected.identity != id.identity() {
            return Err(Error::Identity);
        }
        Ok(selected)
    }

    pub(in crate::manifold::server::run) fn front<const WAIT: bool>(
        &mut self,
    ) -> Option<run::Occupied<'_, 'd, A, M, ID, O>> {
        self.rows
            .front(super::lane_index::<WAIT>())
            .map(run::Occupied::from)
    }

    pub(in crate::manifold) fn resume(&mut self) {
        if let Some(mut row) = self.rows.front(super::lane_index::<true>()) {
            row.move_to_back(super::lane_index::<false>());
        }
    }

    pub(in crate::manifold) fn is_empty<const WAIT: bool>(&self) -> bool {
        self.rows.is_vacant(super::lane_index::<WAIT>())
    }

    /// Removes every resident entry through its canonical queue membership,
    /// reporting the roots that survived the exhaustive sweep.
    pub(super) fn drain<C: Copy, L>(
        &mut self,
        ledger: &mut credit::Ledger<'_, O>,
        mut app: Pin<&mut A>,
        life: &mut L,
        handle: C,
    ) -> Residual
    where
        L: life::Mode<C, stream::Id, Retention = M>,
    {
        use run::Entry;
        let mut indices = 0..self.rows.capacity();
        while let Some(row) = self.rows.scan(&mut indices) {
            let slot = row.remove();
            let flow = {
                use life::exchange::Id;
                Id::new(handle, slot.identity.stream_id())
            };
            match slot.entry {
                Entry::Stopped => continue,
                entry @ (Entry::Reserved | Entry::Responding(_) | Entry::Duplex(_)) => drop(entry),
                Entry::Incoming(input) => {
                    let release = A::release::<O>(input);
                    if let Discard::Rejected { release, error } =
                        release.try_discard(ledger, life.body(flow))
                    {
                        life.diagnostic(&error);
                        release.discard(life.body(flow));
                    }
                }
                active => drop(active.release(app.as_mut(), life, flow)),
            }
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

type RequestEntry<'d, A, M, const ID: u8, O> = run::Entry<
    <A as run::Application<'d, ID>>::Incoming<O>,
    Code,
    run::Duplex<'d, <A as duplex::Application<'d>>::Duplex>,
    <A as run::Application<'d, ID>>::Task,
    Pending<'d, Initial<M>>,
    Plan<Chunk<'d>>,
>;

pub struct Slot<'d, A: run::Application<'d, ID>, M: release::Mode, const ID: u8, O: credit::Origin>
{
    pub(in crate::manifold::server::run) identity: requests::Identity,
    pub(in crate::manifold::server::run) finished: bool,
    pub(in crate::manifold::server::run) method: Method,
    pub(in crate::manifold) entry: RequestEntry<'d, A, M, ID, O>,
}

fn refusal(error: Insert<key::Handle<Tag>>) -> ErrorCode {
    match error {
        Insert::Full { .. } => ErrorCode::ExcessiveLoad,
        Insert::Physical(_) => ErrorCode::Internal,
    }
}

impl<'d, A: run::Application<'d, ID>, M: release::Mode, const ID: u8, O: credit::Origin>
    Slot<'d, A, M, ID, O>
{
    fn new<const STOPPED: bool>(id: requests::Id) -> Self {
        Self {
            identity: id.identity(),
            finished: false,
            method: Method::Other,
            entry: if STOPPED {
                run::Entry::Stopped
            } else {
                run::Entry::Reserved
            },
        }
    }
}
