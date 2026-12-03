use sark_http::{
    field::metadata::{block, section::rules},
    payload::compress::dynamic::hash,
};

use crate::manifold::{
    Phase,
    server::{deadline::state::State, failure::Build},
};
pub(super) mod egress;
pub(in crate::manifold) mod finish;
use std::pin;

use dope::core::driver::schedule::clock;
use dope_quic::{
    conn::{id, scope, stream::resident::Handle},
    errors,
    stream::{self, release, send::admit::Cause},
    wire::stream::Id,
};
use finish::Retire;
use flow::report::Report;
use io::ingress::schedule;
use o3::{buffer::hold::evidence, depot::arena::hash::errors::Create};
use owners::Projection;
use requests::exchange::{Reset, Termination};
use sark_core::{
    deadline::Poll,
    life::{self, audit, exchange, session},
};

use crate::{
    conn::{self, io, io::write::Gate},
    frame,
    link::Flush,
    manifold,
    manifold::{
        flow, owners, requests,
        server::{self, deadline, failure, rotation, startup, task::ingress::head},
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
    Projection::new(life, handle).discarded(retired, stream, Cause::Reset);
    result
}

pub struct Session<
    'd,
    A: head::Application<'d, ID>,
    const ID: u8,
    L: rotation::Policy<'d> = session::Disabled,
    E = deadline::Disabled,
    M: release::Mode = evidence::Off,
> {
    pub(in crate::manifold) h3: manifold::Session<'d, A::Plan, block::Plan>,
    pub(in crate::manifold) requests: server::raw::Book<'d, A, M, ID>,
    pub(super) rotation: L::Drain,
    pub(in crate::manifold) deadline: E,
}

impl<
    'd,
    A: head::Application<'d, ID>,
    L: rotation::Policy<'d>,
    E: State<'d>,
    M: release::Mode,
    const ID: u8,
> Session<'d, A, ID, L, E, M>
{
    pub(super) fn try_new<P: deadline::Policy<'d, State = E>>(
        config: &startup::Setup,
        policy: &P,
        seed: hash::Seed,
    ) -> Result<Self, Build> {
        let mut h3 =
            manifold::Session::from_seed(config.protocol.clone(), seed).map_err(Build::Protocol)?;
        let requests = server::raw::Book::try_new(config).map_err(Build::Requests)?;
        let deadline = policy
            .try_state(config.requests.capacity())
            .map_err(Build::Deadlines)?;
        schedule::Credit::new(h3.h3_mut()).hold();
        Ok(Self {
            h3,
            requests,
            rotation: L::drain(),
            deadline,
        })
    }

    pub(super) fn deadline(&mut self) -> Option<clock::Deadline<'d>> {
        let drain = rotation::State::deadline(&self.rotation);
        let entry = E::deadline(&self.deadline);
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
        quic.resident_owner(origin)?;
        let Some(handle) = quic.resident_handle(id) else {
            return Ok(Phase::Missing);
        };
        let Some(owner) = requests::Identity::new(handle.local()) else {
            return Ok(Phase::Missing);
        };
        let Some(index) = quic.try_slot(handle)? else {
            return Ok(Phase::Missing);
        };
        Ok(self.requests.entries.phase(owner, index))
    }

    pub(super) fn expire_due<O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>, R>(
        &mut self,
        mut app: pin::Pin<&mut A>,
        life: &mut O,
        conn: &mut scope::Access<'_, 'd, ID, R>,
        handle: id::Handle<id::Driver<'d>, ID>,
        now: clock::Moment<'d>,
    ) -> Result<Drive, deadline::Expire>
    where
        R: stream::Retain<'d>,
    {
        let due = match E::poll_due(&mut self.deadline, now) {
            Poll::Idle => return Ok(Drive::Idle),
            Poll::Renewed => return Ok(Drive::Progress),
            Poll::Expired(due) => due,
        };
        let Some(id) = self.requests.entries.try_id(due.key) else {
            return Ok(Drive::Progress);
        };
        let flow = exchange::Id::new(handle, id.stream_id());
        let expiry = flow.begin_expiry(life, due.phase);
        let resident = self
            .h3
            .bind(conn, id.local())
            .map_err(deadline::Expire::Target)?;
        discard_response(&mut self.h3, life, handle, id.stream_id())
            .map_err(|error| deadline::Expire::Credit(error.into()))?;
        let held = match self.requests.entries.entry(id) {
            Ok(entry) => entry.reserve().ok(),
            Err(_) => None,
        };
        self.h3
            .ingress()
            .reject(conn, id.stream_id())
            .map_err(deadline::Expire::Credit)?;
        let code = frame::ErrorCode::RequestCancelled;
        let reason = errors::Code::from_u16(code.wire_code());
        conn.try_stop(resident, reason)
            .map_err(|error| deadline::Expire::Stop(error.into()))?;
        Projection::new(life, handle).reset_bound(conn, resident, code);
        match held {
            Some(reserved) => reserved.discard(),
            None => {
                self.requests
                    .stop::<_, _, false>(id, &mut self.h3, app.as_mut(), life, conn, resident, flow)
                    .map_err(deadline::Expire::Request)?;
            }
        }
        let retired = self.release(conn, id, now).map_err(|error| match error {
            Retire::Target(error) => deadline::Expire::Target(error),
            Retire::Schedule(error) => deadline::Expire::Schedule(error),
        });
        expiry.finish(life);
        retired?;
        Ok(Drive::Progress)
    }

    fn release<R: stream::Recv>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, R>,
        id: requests::Id,
        now: clock::Moment<'d>,
    ) -> Result<(), Retire> {
        finish::retained(&mut self.deadline, id, now)?;
        if !self.requests.entries.contains(id) {
            finish::retire_slot(&mut self.h3, quic, id, false)?;
        }
        Ok(())
    }

    pub(in crate::manifold::server) fn finish<R, O>(
        &mut self,
        quic: &mut scope::Access<'_, 'd, ID, R>,
        id: requests::Id,
        life: &mut O,
        flow: exchange::Id<id::Handle<id::Driver<'d>, ID>, Id>,
        outcome: life::Outcome,
        now: clock::Moment<'d>,
    ) -> Result<(), Retire>
    where
        R: stream::Recv,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>,
    {
        let retired = self.release(quic, id, now);
        flow.retire(life, outcome);
        retired
    }

    pub(in crate::manifold) fn flush_h3<
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        R,
    >(
        &mut self,
        life: &mut O,
        quic: &mut scope::Access<'_, 'd, ID, R>,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) where
        R: stream::Retain<'d>,
    {
        match self.h3.egress().flush_with(quic, life, handle) {
            Ok(report) => self.account(report),
            Err(error) => {
                life.failure(failure::Event::Connection {
                    conn: handle,
                    error: &error,
                });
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
            || !self.requests.entries.is_empty::<false>()
            || self.egress_work().is_some()
    }

    pub(super) fn egress_work(&self) -> Option<egress::Work> {
        let h3 = self.h3.h3();
        match (
            h3.queues.has_write(&h3.qpack.feedback) || h3.qpack.is_pending(),
            h3.session.write_gate(),
            !self.requests.entries.is_empty::<true>(),
        ) {
            (true, Gate::Open, _) => Some(egress::Work::Flush),
            (false, _, true) => Some(egress::Work::Resume),
            _ => None,
        }
    }

    pub(super) fn account(&mut self, report: Report) {
        if report.has_release() || report.flush() == Flush::Drained {
            self.requests.entries.resume();
        }
    }

    pub(in crate::manifold::server) fn finish_input<
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>
            + failure::Sink<id::Handle<id::Driver<'d>, ID>>,
        R: stream::Recv,
    >(
        &mut self,
        app: &A,
        life: &mut O,
        quic: &mut scope::Access<'_, 'd, ID, R>,
        handle: id::Handle<id::Driver<'d>, ID>,
        id: requests::Id,
        now: clock::Moment<'d>,
    ) {
        let stream = id.stream_id();
        let finished = self.requests.try_finish(
            id,
            app,
            head::Head {
                h3: &mut self.h3,
                deadline: &mut self.deadline,
                life,
                conn: quic,
                handle,
                now,
            },
        );
        match finished {
            Ok(Termination::InputFinished | Termination::Retained) => {}
            Ok(Termination::Cancelled) => {
                let retired =
                    finish::removed(&mut self.h3, &mut self.deadline, now, quic, id, false);
                exchange::Id::new(handle, stream).retire(life, life::Outcome::Cancelled);
                if let Err(error) = retired {
                    manifold::close_connection_scoped(quic, error.code());
                }
            }
            Ok(Termination::Removed) => {
                if let Err(error) =
                    finish::removed(&mut self.h3, &mut self.deadline, now, quic, id, false)
                {
                    manifold::close_connection_scoped(quic, error.code());
                }
            }
            Err(requests::Error::Lookup(error)) => life.diagnostic(&error),
            Err(requests::Error::Identity) => {}
            Err(error) => {
                let code = error.code();
                self.reject(life, quic, handle, id, code, now)
            }
        }
    }
    pub(in crate::manifold::server) fn reject<
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>,
        R: stream::Recv,
    >(
        &mut self,
        life: &mut O,
        quic: &mut scope::Access<'_, 'd, ID, R>,
        handle: id::Handle<id::Driver<'d>, ID>,
        id: requests::Id,
        code: frame::ErrorCode,
        now: clock::Moment<'d>,
    ) {
        let stream = id.stream_id();
        let resident = match self.h3.bind(quic, id.local()) {
            Ok(resident) => resident,
            Err(error) => {
                manifold::close_connection_scoped(quic, error.code());
                return;
            }
        };
        if let Err(error) = self.h3.ingress().reject(quic, stream) {
            life.diagnostic(&error);
            manifold::close_connection_scoped(quic, error.code());
            return;
        }
        let app = errors::Code::from_u16(code.wire_code());
        if let Err(error) = quic.try_stop(resident, app) {
            let error: manifold::Error = error.into();
            manifold::close_connection_scoped(quic, error.code());
            return;
        }
        let proof = life.body(exchange::Id::new(handle, stream));
        match self.requests.reset(id, proof) {
            Ok(Reset::Cancelled | Reset::Missing) => {}
            Err(error) => {
                manifold::close_connection_scoped(quic, error.code());
                return;
            }
        }
        Projection::new(life, handle).reset_bound(quic, resident, code);
        if let Err(error) = self.finish(
            quic,
            id,
            life,
            exchange::Id::new(handle, stream),
            life::Outcome::Rejected,
            now,
        ) {
            manifold::close_connection_scoped(quic, error.code());
        }
    }

    pub(in crate::manifold::server) fn reject_new<'scope, O, R>(
        &mut self,
        life: &mut O,
        quic: &mut scope::Access<'scope, 'd, ID, R>,
        handle: id::Handle<id::Driver<'d>, ID>,
        resident: Handle<'scope>,
        failure: Create<requests::Tag>,
    ) where
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>,
        R: stream::Recv,
    {
        let code = match failure {
            Create::Full { .. } => frame::ErrorCode::ExcessiveLoad,
            Create::Occupied { .. } => {
                manifold::close_connection_scoped(quic, frame::ErrorCode::Internal);
                return;
            }
        };
        self.reject_fresh(life, quic, handle, resident, code);
    }

    pub(in crate::manifold::server) fn reject_fresh<
        'scope,
        O: life::Mode<id::Handle<id::Driver<'d>, ID>, Id, Retention = M>,
        R: stream::Recv,
    >(
        &mut self,
        life: &mut O,
        quic: &mut scope::Access<'scope, 'd, ID, R>,
        handle: id::Handle<id::Driver<'d>, ID>,
        resident: Handle<'scope>,
        code: frame::ErrorCode,
    ) {
        let stream = resident.id();
        let flow = exchange::Id::new(handle, stream);
        life.observe(life::Event::ExchangeOpened(flow));
        let rejected: Result<(), manifold::Error> = 'reject: {
            if let Err(error) = self.h3.ingress().reject(quic, stream) {
                break 'reject Err(error);
            }
            let app = errors::Code::from_u16(code.wire_code());
            if let Err(error) = quic.try_stop(resident, app) {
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
}
