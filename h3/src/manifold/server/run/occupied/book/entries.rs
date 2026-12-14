use crate::{
    conn::io::{replies::Pending, write::plan::Plan},
    frame::ErrorCode,
    manifold::{
        Phase,
        encoder::pending::Initial,
        requests::{self, Tag},
        server::{failure::Build, rotation, run, startup},
    },
};
use dope::core::driver::schedule::clock::Moment;
use dope_quic::{stream::release, wire::stream};
use o3::{
    buffer::segments,
    depot::{
        arena::slab::key,
        map::{self, keyed::exact::phase},
    },
};
use sark_core::{
    body::credit::{self, Discard},
    http::payload::response::{Method, dispatch::chunk::Chunk, status::Code},
    life::{self, Outcome},
    manifold::{
        duplex,
        schedule::{
            Insert, Records,
            seat::exchange::{Bound, Clock, Policy, Streams},
        },
    },
};
use std::{ops::ControlFlow, pin::Pin};

type Rows<'d, A, M, const ID: u8, O, E> =
    Streams<key::Handle<Tag>, Slot<'d, A, M, ID, O>, { super::LANES }, E>;

pub(in crate::manifold) struct Entries<
    'd,
    A: run::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
    O: credit::Origin,
    E: Clock<'d>,
> {
    pub(in crate::manifold) rows: Rows<'d, A, M, ID, O, E>,
    buffers: run::Buffers<'d>,
}

type Admission<'a, 'd, A, M, const ID: u8, O, E> = (
    run::Occupied<'a, 'd, A, M, ID, O, E>,
    &'a run::Buffers<'d>,
    bool,
);

pub(in crate::manifold::server) struct Free<
    'a,
    'd,
    A: run::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
    O: credit::Origin,
    E: Clock<'d>,
> {
    id: requests::Id,
    row: Bound<'a, 'd, key::Handle<Tag>, Slot<'d, A, M, ID, O>, { super::LANES }, E, phase::Vacant>,
}
type Pick<'a, 'd, A, M, const ID: u8, O, E> = ControlFlow<
    run::Occupied<'a, 'd, A, M, ID, O, E>,
    Result<Free<'a, 'd, A, M, ID, O, E>, ErrorCode>,
>;

impl<
    'd,
    A: run::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
    O: credit::Origin,
    E: Clock<'d>,
> Entries<'d, A, M, ID, O, E>
{
    pub(super) fn try_new(
        plan: &startup::Setup,
        policy: &impl Policy<'d, State = E>,
    ) -> Result<Self, Build> {
        let rows = Records::try_new(
            plan.protocol.ready_plan(),
            plan.protocol.stream_plan().capacity(),
        )
        .map_err(Build::Requests)?;
        let cap = plan.chunks.get();
        let buffers = run::Buffers {
            request: plan.request,
            connection: plan.connection,
            segments: segments::raw::Inbox::try_new(segments::Plan {
                segments: cap,
                chains: cap / 2,
            })
            .map_err(Build::Requests)?,
        };
        Ok(Self {
            rows: Streams::try_attach(rows, policy).map_err(Build::Deadlines)?,
            buffers,
        })
    }

    pub(in crate::manifold) fn admit(
        &mut self,
        id: Option<requests::Id>,
        rotation: &impl rotation::State<'d>,
        now: Moment<'d>,
    ) -> Result<Admission<'_, 'd, A, M, ID, O, E>, ErrorCode> {
        match Self::select(&mut self.rows, id) {
            ControlFlow::Break(row) => Ok((row, &self.buffers, false)),
            ControlFlow::Continue(free) => {
                if let Err(rotation::Admission::Draining { .. }) = rotation.accepting() {
                    return Err(ErrorCode::RequestRejected);
                }
                Ok((free?.insert(Some(now)), &self.buffers, true))
            }
        }
    }

    pub(in crate::manifold::server) fn pick(
        &mut self,
        id: Option<requests::Id>,
    ) -> Pick<'_, 'd, A, M, ID, O, E> {
        Self::select(&mut self.rows, id)
    }

    fn select<'a>(
        rows: &'a mut Rows<'d, A, M, ID, O, E>,
        id: Option<requests::Id>,
    ) -> Pick<'a, 'd, A, M, ID, O, E> {
        ControlFlow::Continue(match id {
            Some(id) => match rows.select(id.entry()) {
                Ok(map::Entry::Occupied(row)) => {
                    return ControlFlow::Break(run::Occupied::from(row));
                }
                Ok(map::Entry::Vacant(row)) => Ok(Free { id, row }),
                Err(error) => Err(refusal(error)),
            },
            None => Err(ErrorCode::Internal),
        })
    }

    pub(in crate::manifold) fn selected(
        &mut self,
        key: key::Handle<Tag>,
    ) -> Option<run::Occupied<'_, 'd, A, M, ID, O, E>> {
        self.rows.occupied(key).map(run::Occupied::from)
    }

    pub(in crate::manifold) fn resolve(
        &mut self,
        owner: Option<requests::Identity>,
        finished: bool,
    ) -> Option<super::Input<'_, 'd, A, M, ID, O, E>> {
        let mut entry = run::Occupied::from(self.rows.occupied(owner?.entry()?)?);
        if finished {
            entry.finished = true;
        }
        Some((entry, &self.buffers))
    }

    pub(in crate::manifold) fn phase(&self, owner: requests::Identity) -> Phase {
        match owner.entry().and_then(|key| self.rows.rows().get(key)) {
            Some(slot) if slot.identity == owner => slot.entry.phase(),
            _ => Phase::Missing,
        }
    }

    pub(in crate::manifold) fn reserved(&self) -> impl Iterator<Item = requests::Identity> + '_ {
        use run::Entry;
        self.rows
            .rows()
            .values()
            .filter_map(|slot| matches!(&slot.entry, Entry::Reserved).then_some(slot.identity))
    }

    pub(in crate::manifold::server::run) fn front<const WAIT: bool>(
        &mut self,
    ) -> Option<run::Occupied<'_, 'd, A, M, ID, O, E>> {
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
        self.rows.rows().is_vacant(super::lane_index::<WAIT>())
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
        let mut indices = 0..self.rows.rows().capacity();
        while !self.rows.rows().is_empty()
            && let Some(row) = self.rows.scan(&mut indices)
        {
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
            entries: self.rows.rows().len(),
            ready: usize::from(self.rows.rows().has_work()),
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
    pub(in crate::manifold::server) finished: bool,
    pub(in crate::manifold::server::run) method: Method,
    pub(in crate::manifold) entry: RequestEntry<'d, A, M, ID, O>,
}

fn refusal(error: Insert<key::Handle<Tag>>) -> ErrorCode {
    match error {
        Insert::Full { .. } => ErrorCode::ExcessiveLoad,
        Insert::Physical(_) => ErrorCode::Internal,
    }
}

impl<
    'a,
    'd,
    A: run::Application<'d, ID>,
    M: release::Mode,
    const ID: u8,
    O: credit::Origin,
    E: Clock<'d>,
> Free<'a, 'd, A, M, ID, O, E>
{
    pub(in crate::manifold::server) fn insert(
        self,
        now: Option<Moment<'d>>,
    ) -> run::Occupied<'a, 'd, A, M, ID, O, E> {
        let value = Slot {
            identity: self.id.identity(),
            finished: false,
            method: Method::Other,
            entry: if now.is_none() {
                run::Entry::Stopped
            } else {
                run::Entry::Reserved
            },
        };
        run::Occupied::from(self.row.insert(value, now))
    }
}
