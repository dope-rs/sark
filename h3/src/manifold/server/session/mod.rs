use sark_http::{
    field::{
        date,
        metadata::{block, section::rules},
    },
    payload::compress::dynamic::hash,
};

use crate::manifold::{Phase, server::failure::Build};
pub(super) mod egress;
pub(in crate::manifold) mod retire;
mod timers;
use std::pin;
pub(in crate::manifold) use timers::Timers;

use dope::core::driver::schedule::clock;
use dope_quic::{
    conn::{
        id, scope,
        stream::resident::{Handle, Owner},
    },
    errors,
    stream::{self, release},
    wire::stream::Id,
};
use flow::report::Report;
use io::ingress::schedule;
use o3::{buffer::hold::evidence, depot::arena::slab::key};
use owners::Projection;
use sark_core::{
    deadline::{Poll, control},
    life::{
        self, audit, exchange,
        session::{self, report},
    },
};
use sark_http::owner::cause::Staging;

use crate::{
    conn::{self, io, io::write::Gate},
    frame,
    link::Flush,
    manifold,
    manifold::{
        flow, owners, requests,
        server::{rotation, run, startup},
    },
};

/// Request-side roots that must read zero before the request owner retires.
const REQUEST_ROOTS: audit::Capability = audit::Capability::REQUEST_BOOK_ENTRIES
    .union(audit::Capability::PRE_ADMISSION_BYTES)
    .union(audit::Capability::PRE_ADMISSION_CHUNKS)
    .union(audit::Capability::REQUEST_READY_NODES);

pub(super) enum Drive {
    Idle,
    Progress,
}

pub(in crate::manifold) fn discard_response<C: Copy>(
    h3: &mut manifold::Session<'_, impl rules::Policy, block::Plan>,
    life: &mut impl life::Mode<C, Id>,
    handle: C,
    stream: Id,
) -> Result<(), conn::Error> {
    let (retired, result) = match h3.h3_mut().queues.discard(stream) {
        Ok(retired) => (retired, Ok(())),
        Err((error, retired)) => (retired, Err(error)),
    };
    Projection::new(life, handle).retired(stream, retired, Staging::Reset);
    result
}

pub struct Session<
    'd,
    A: run::Application<'d, ID>,
    const ID: u8,
    L: rotation::Policy<'d> = session::Disabled,
    E: control::State<'d, key::Handle<requests::Tag>> = (),
    M: release::Mode = evidence::Off,
> {
    pub(in crate::manifold) h3: manifold::Session<'d, A::Plan, block::Plan>,
    pub(in crate::manifold) requests: run::Book<'d, A, M, ID>,
    pub(super) rotation: L::Drain,
    pub(in crate::manifold) deadline: Timers<'d, E>,
    pub(in crate::manifold) clock: date::Sampled,
}

impl<
    'd,
    A: run::Application<'d, ID>,
    L: rotation::Policy<'d>,
    E: control::State<'d, key::Handle<requests::Tag>>,
    M: release::Mode,
    const ID: u8,
> Session<'d, A, ID, L, E, M>
{
    pub(super) fn try_new<P: control::Policy<'d, key::Handle<requests::Tag>, State = E>>(
        config: &startup::Setup,
        policy: &P,
        seed: hash::Seed,
    ) -> Result<Self, Build> {
        let mut h3 =
            manifold::Session::from_seed(config.protocol.clone(), seed).map_err(Build::Protocol)?;
        let requests = run::Book::try_new(config).map_err(Build::Requests)?;
        let deadline = policy
            .try_state(config.protocol.ready_plan().capacity())
            .map_err(Build::Deadlines)?;
        schedule::Credit::new(h3.h3_mut()).hold();
        Ok(Self {
            h3,
            requests,
            rotation: L::drain(),
            deadline: Timers::new(deadline),
            clock: date::Sampled::default(),
        })
    }

    pub(super) fn deadline(&self) -> Option<clock::Deadline<'d>> {
        let drain = rotation::State::deadline(&self.rotation);
        let entry = self.deadline.state.deadline();
        match (drain, entry) {
            (Some(drain), Some(entry)) => Some(drain.min(entry)),
            (Some(drain), None) => Some(drain),
            (None, Some(entry)) => Some(entry),
            (None, None) => None,
        }
    }

    /// Reads the request phase under its connection's resident identity proof.
    pub fn phase<R: stream::Recv>(
        &self,
        quic: &mut scope::Access<'_, 'd, ID, R>,
        id: Id,
    ) -> Result<Phase, manifold::Error> {
        let Some(origin) = self.h3.h3().origin() else {
            return Ok(Phase::Missing);
        };
        Owner::try_new(quic, origin)?;
        let Some(handle) = quic.registry().handle(id) else {
            return Ok(Phase::Missing);
        };
        let Some(owner) = requests::Identity::new(handle.local()) else {
            return Ok(Phase::Missing);
        };
        Ok(self
            .requests
            .account
            .inspect(|entries| entries.phase(owner)))
    }

    pub(super) fn expire_due<O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>, R>(
        &mut self,
        app: pin::Pin<&mut A>,
        life: &mut O,
        conn: &mut scope::Access<'_, 'd, ID, R>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
    ) -> Result<Drive, frame::ErrorCode>
    where
        R: stream::Retain<'d>,
        E::Due: Into<control::Due<key::Handle<requests::Tag>>>,
    {
        let due = match self.deadline.state.poll_due(now) {
            Poll::Idle => return Ok(Drive::Idle),
            Poll::Renewed => return Ok(Drive::Progress),
            Poll::Expired(due) => due.into(),
        };
        let expired = self.requests.account.enter(|entries, mut ledger| {
            let Some(selected) = entries.selected(due.key) else {
                return Ok::<_, frame::ErrorCode>(None);
            };
            let id = selected.id();
            let flow = exchange::Id::new(handle, id.stream_id());
            let expiry = flow.begin_expiry(life, due.phase);
            let resident = self
                .h3
                .bind(conn, id.local())
                .map_err(|error| error.code())?;
            discard_response(&mut self.h3, life, handle, id.stream_id())
                .map_err(|error| error.code::<false>())?;
            self.h3
                .ingress()
                .reject(conn, id.stream_id())
                .map_err(|error| error.code())?;
            let code = frame::ErrorCode::RequestCancelled;
            let reason = errors::Code::from_u16(code.wire_code());
            conn.sender()
                .try_stop(resident, reason)
                .map_err(|error| manifold::Error::from(error).code())?;
            Projection::new(life, handle).reset_bound(conn, resident, code);
            let removed = if selected.entry.phase() == Phase::Reserved {
                selected.remove();
                true
            } else {
                let (_, removed) = run::Book::stop::<_, _, false, _>(
                    selected,
                    (&mut self.h3, &mut ledger),
                    app,
                    life,
                    conn,
                    (resident, None),
                    flow,
                )
                .map_err(|error| error.code())?;
                removed
            };
            Ok(Some(((id, removed), expiry)))
        })?;
        let Some((request, expiry)) = expired else {
            return Ok(Drive::Progress);
        };
        let retired = self.release(conn, request, now);
        expiry.finish(life);
        retired?;
        Ok(Drive::Progress)
    }

    fn release<R: stream::Recv>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, R>,
        (id, removed): (requests::Id, bool),
        now: clock::Moment<'d>,
    ) -> Result<(), frame::ErrorCode> {
        retire::retained(&mut self.deadline, id, now)?;
        if removed {
            retire::slot(&mut self.h3, quic, id, false)?;
        }
        Ok(())
    }

    pub(in crate::manifold::server) fn finish<R, O>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, R>,
        retired: (requests::Id, bool),
        life: &mut O,
        flow: exchange::Id<id::Handle<id::Driver<'d>, ID>, Id>,
        outcome: life::Outcome,
        now: clock::Moment<'d>,
    ) -> Result<(), frame::ErrorCode>
    where
        R: stream::Recv,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>,
    {
        let retired = self.release(quic, retired, now);
        flow.retire(life, outcome);
        retired
    }

    pub(in crate::manifold) fn flush_h3<
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + report::Report<id::Handle<id::Driver<'d>, ID>, Id, conn::Error>,
        R,
    >(
        &mut self,
        life: &mut O,
        quic: &mut scope::Access<'_, 'd, ID, R>,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) where
        R: stream::Retain<'d>,
    {
        match self
            .h3
            .egress()
            .flush_with::<false, _, _, _>(quic, life, handle)
        {
            Ok(report) => self.account(report),
            Err(error) => {
                life.external(report::Scope::Connection(handle), &error);
                manifold::close_connection_scoped(quic, error.code());
            }
        }
    }

    /// Retires this session's roots; the runtime-wide task budget is not observable here.
    pub(in crate::manifold::server) fn cancel_owned<O>(
        self,
        app: pin::Pin<&mut A>,
        life: &mut O,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) -> audit::Snapshot
    where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>,
    {
        let Self {
            h3,
            requests,
            rotation,
            deadline,
            clock: _,
        } = self;
        let closed = Projection::new(life, handle).close(h3);
        let snapshot = requests.drain_owned(app, life, handle);
        let owners = usize::from(!snapshot.is_zero(REQUEST_ROOTS));
        let snapshot = closed.apply(
            snapshot
                .owner_bytes(owners)
                .owners(owners)
                .live_tasks(0)
                .task_slots(0),
        );
        drop((rotation, deadline));
        snapshot
    }

    pub(in crate::manifold::server) fn has_work(&self) -> bool {
        schedule::Status::new(self.h3.h3()).has_work()
            || self
                .requests
                .account
                .inspect(|entries| !entries.is_empty::<false>())
            || self.egress_work().is_some()
    }

    pub(super) fn egress_work(&self) -> Option<egress::Work> {
        let h3 = self.h3.h3();
        if h3.queues.has_write(&h3.qpack.feedback) || h3.qpack.is_pending() {
            matches!(h3.session.write_gate(), Gate::Open).then_some(egress::Work::Flush)
        } else {
            self.requests
                .account
                .inspect(|entries| !entries.is_empty::<true>())
                .then_some(egress::Work::Resume)
        }
    }

    pub(super) fn account(&mut self, report: Report) {
        if report.has_release() || report.flush() == Flush::Drained {
            self.requests
                .account
                .enter(|entries, _ledger| entries.resume());
        }
    }
}

pub(in crate::manifold::server) fn reject_fresh<'scope, 'd, const ID: u8, R: stream::Recv>(
    h3: &mut manifold::Session<'d, impl rules::Policy, block::Plan>,
    life: &mut impl life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention: release::Mode>,
    quic: &mut scope::Access<'scope, 'd, ID, R>,
    handle: id::Handle<id::Driver<'d>, ID>,
    resident: Handle<'scope>,
    code: frame::ErrorCode,
) {
    let stream = resident.id();
    let flow = exchange::Id::new(handle, stream);
    life.observe(life::Event::ExchangeOpened(flow));
    let rejected: Result<(), manifold::Error> = 'reject: {
        if let Err(error) = h3.ingress().reject(quic, stream) {
            break 'reject Err(error);
        }
        let app = errors::Code::from_u16(code.wire_code());
        if let Err(error) = quic.sender().try_stop(resident, app) {
            break 'reject Err(error.into());
        }
        Projection::new(life, handle).reset_bound(quic, resident, code);
        Ok(())
    };
    flow.retire(life, life::Outcome::Rejected);
    if let Err(error) = rejected {
        manifold::close_connection_scoped(quic, error.code());
    }
}
