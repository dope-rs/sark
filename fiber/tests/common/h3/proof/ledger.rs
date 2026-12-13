use dope_quic::wire::stream::Id;
use o3::buffer::{hold, segments};
use sark_core::{
    http::owner::{
        Change,
        cause::{Acquire, Staging, Transport},
    },
    life::{Event, Outcome, audit},
    manifold::deadline::Phase,
};

use crate::common::h3::proof::{ConnKey, Endpoint, Metric, charge};

#[derive(Debug)]
pub enum Error {
    Add(Metric, usize, usize),
    Remove(Metric, usize, usize),
    Charge(hold::Overflow),
    Repeated {
        previous: usize,
        incoming: usize,
    },
    Terminal {
        previous: Outcome,
        incoming: Outcome,
    },
}

fn mark(position: &mut Option<usize>, incoming: usize) -> Result<(), Error> {
    if let Some(previous) = position.replace(incoming) {
        return Err(Error::Repeated { previous, incoming });
    }
    Ok(())
}

pub struct Credit {
    pub reservations: usize,
    pub unit_reservations: usize,
    pub reserved_bytes: usize,
    pub reserved_chunks: segments::Count,
    pub owner_bytes: usize,
    pub owner_count: segments::Count,
}

impl Default for Credit {
    fn default() -> Self {
        Self {
            reservations: 0,
            unit_reservations: 0,
            reserved_bytes: 0,
            reserved_chunks: segments::Count::EMPTY,
            owner_bytes: 0,
            owner_count: segments::Count::EMPTY,
        }
    }
}

#[derive(Default)]
pub struct Response {
    pub charge: hold::Charge,
    pub body_bytes: usize,
    pub ownership: Ownership,
    pub staging: hold::Charge,
    pub transport: hold::Charge,
    pub settled: hold::Charge,
    pub linked: hold::Charge,
}

#[derive(Default)]
pub struct Ownership {
    pub copies: usize,
    pub materialized: usize,
    pub changes: usize,
    pub chunks: usize,
    pub peer_release: bool,
    pub discarded: hold::Charge,
    pub stopped: hold::Charge,
}

impl Response {
    fn settle(&mut self, charge: hold::Charge) -> Result<(), Error> {
        self.settled = self.settled.try_add(charge).map_err(Error::Charge)?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Refused,
    Rejected,
    Cancelled,
    Immediate,
    Task,
}

#[derive(Default)]
pub struct Reply {
    pub(crate) tails_sent: bool,
    pub status_ok: Option<bool>,
}

#[derive(Default)]
pub struct Order {
    pub opened: Option<usize>,
    pub head: Option<usize>,
    pub input: Option<usize>,
    scope: Option<usize>,
    pub task: Option<usize>,
    pub commit: Option<usize>,
    done: Option<usize>,
    pub retired: Option<usize>,
}

#[derive(Default)]
pub struct Tasks {
    pub pending: bool,
    pub ready: usize,
    pub pending_after_ready: bool,
    cancelled: usize,
}

#[derive(Default)]
pub struct Expiry {
    pub count: usize,
    pub phase: Option<Phase>,
    pub admission_timeout: bool,
}

#[derive(Default)]
pub struct Entry {
    pub reply: Reply,
    pub credit: Credit,
    pub response: Response,
    pub order: Order,
    pub tasks: Tasks,
    pub expiry: Expiry,
    pub terminal: Option<Outcome>,
    pub observed: bool,
}

impl Entry {
    pub fn admission(&self) -> Option<Admission> {
        let order = [
            self.order.opened,
            self.order.head,
            self.order.input,
            self.order.task,
            self.order.commit,
            self.order.done,
            self.order.retired,
        ];
        if !order.into_iter().flatten().is_sorted() {
            return None;
        }
        Some(
            match (
                self.order.head,
                self.order.input,
                self.order.task,
                self.order.commit,
                self.terminal?,
            ) {
                (None, None, None, None, Outcome::Rejected) => Admission::Refused,
                (Some(_), Some(_), None, None, Outcome::Rejected) => Admission::Rejected,
                (Some(_), Some(_), None, None, Outcome::Cancelled) => Admission::Cancelled,
                (Some(_), Some(_), None, Some(_), Outcome::Completed) => Admission::Immediate,
                (Some(_), Some(_), Some(_), Some(_), Outcome::Completed) => Admission::Task,
                _ => return None,
            },
        )
    }

    pub fn is_immediate(&self) -> bool {
        let order = [
            self.order.opened,
            self.order.head,
            self.order.input,
            self.order.commit,
            self.order.scope,
            self.order.done,
            self.order.retired,
        ];
        self.terminal == Some(Outcome::Completed)
            && order.iter().all(Option::is_some)
            && order.is_sorted()
    }

    pub(crate) fn apply<C: Copy>(
        &mut self,
        event: Event<C, Id>,
        order: usize,
    ) -> Result<(), Error> {
        self.observed = true;
        match event {
            Event::PreAdmissionReserved { bytes, chunks, .. } => {
                self.credit.reservations += 1;
                self.credit.unit_reservations += usize::from(bytes == 1);
                let credit = &mut self.credit;
                credit.reserved_bytes = credit.reserved_bytes.checked_add(bytes).ok_or(
                    Error::Add(Metric::ReservedBytes, credit.reserved_bytes, bytes),
                )?;
                credit.reserved_chunks =
                    credit
                        .reserved_chunks
                        .checked_add(chunks)
                        .ok_or(Error::Add(
                            Metric::ReservedChunks,
                            credit.reserved_chunks.into_raw() as usize,
                            chunks.into_raw() as usize,
                        ))?;
            }
            Event::PreAdmissionReleased { bytes, chunks, .. } => {
                let credit = &mut self.credit;
                credit.reserved_bytes =
                    credit
                        .reserved_bytes
                        .checked_sub(bytes)
                        .ok_or(Error::Remove(
                            Metric::ReservedBytes,
                            credit.reserved_bytes,
                            bytes,
                        ))?;
                credit.reserved_chunks =
                    credit
                        .reserved_chunks
                        .checked_sub(chunks)
                        .ok_or(Error::Remove(
                            Metric::ReservedChunks,
                            credit.reserved_chunks.into_raw() as usize,
                            chunks.into_raw() as usize,
                        ))?;
            }
            Event::RequestOwnerAcquired { charge, .. } => {
                let credit = &mut self.credit;
                credit.owner_bytes =
                    credit
                        .owner_bytes
                        .checked_add(charge.bytes)
                        .ok_or(Error::Add(
                            Metric::OwnerBytes,
                            credit.owner_bytes,
                            charge.bytes,
                        ))?;
                credit.owner_count =
                    credit
                        .owner_count
                        .checked_add(charge.owners)
                        .ok_or(Error::Add(
                            Metric::OwnerCount,
                            credit.owner_count.into_raw() as usize,
                            charge.owners.into_raw() as usize,
                        ))?;
            }
            Event::ExchangeOpened(_) => mark(&mut self.order.opened, order)?,
            Event::HeadAdmitted(_) => mark(&mut self.order.head, order)?,
            Event::RequestOwnerScopeClosed(_) => {
                mark(&mut self.order.scope, order)?;
                self.credit.owner_bytes = 0;
                self.credit.owner_count = segments::Count::EMPTY;
            }
            Event::InputFinished(_) => mark(&mut self.order.input, order)?,
            Event::TaskAdmitted(_) => mark(&mut self.order.task, order)?,
            Event::TaskPollReady(_) => self.tasks.ready += 1,
            Event::TaskPollPending(_) => {
                self.tasks.pending = true;
                self.tasks.pending_after_ready |= self.tasks.ready != 0;
            }
            Event::TaskCancelled(_) => self.tasks.cancelled += 1,
            Event::ResponseCommitted {
                charge,
                linked,
                body_bytes: bytes,
                ..
            } => {
                mark(&mut self.order.commit, order)?;
                let response = &mut self.response;
                response.staging = response.staging.try_add(charge).map_err(Error::Charge)?;
                response.charge = charge;
                response.linked = linked;
                response.body_bytes = bytes;
            }
            Event::ResponseOwnership(effect) => {
                let response = &mut self.response;
                response.ownership.changes += 1;
                let charge = effect.charge();
                match effect.change() {
                    Change::StagingAcquired(cause) => {
                        response.ownership.chunks += usize::from(cause == Acquire::StreamChunk);
                        response.staging =
                            response.staging.try_add(charge).map_err(Error::Charge)?;
                    }
                    Change::Handoff => {
                        charge::remove(&mut response.staging, charge)?;
                        response.transport =
                            response.transport.try_add(charge).map_err(Error::Charge)?;
                        response.settle(charge)?;
                    }
                    Change::StagingReleased(cause) => {
                        response.ownership.peer_release |= cause == Staging::PeerRetired
                            && self.order.retired.is_some()
                            && charge == response.charge;
                        charge::remove(&mut response.staging, charge)?;
                        match cause {
                            Staging::Reset | Staging::PeerRetired => {
                                let dropped = &mut response.ownership.discarded;
                                *dropped = dropped.try_add(charge).map_err(Error::Charge)?;
                                response.settle(charge)?;
                            }
                            Staging::Closed => response.settle(charge)?,
                            Staging::TransportAccepted | Staging::Buffered => {}
                        }
                    }
                    Change::TransportReleased(cause) => {
                        charge::remove(&mut response.transport, charge)?;
                        if cause == Transport::Stopped {
                            let stopped = &mut response.ownership.stopped;
                            *stopped = stopped.try_add(charge).map_err(Error::Charge)?;
                        }
                    }
                }
            }
            Event::ResponseBodyCopied { written, .. } => {
                self.response.ownership.copies += 1;
                let copied = &mut self.response.ownership.materialized;
                *copied = copied.checked_add(written).ok_or(Error::Add(
                    Metric::CopiedBytes,
                    *copied,
                    written,
                ))?;
            }
            Event::Terminal { outcome, .. } => {
                self.order.done = Some(order);
                if let Some(previous) = self.terminal.replace(outcome) {
                    return Err(Error::Terminal {
                        previous,
                        incoming: outcome,
                    });
                }
            }
            Event::ExchangeRetired(_) => mark(&mut self.order.retired, order)?,
            Event::ExchangeDeadlineExpired { phase, .. } => {
                self.expiry.count += 1;
                self.expiry.phase = Some(phase);
                self.expiry.admission_timeout |= phase == Phase::ResponseAdmission;
            }
            Event::SessionOpened(_)
            | Event::SessionEstablished(_)
            | Event::SessionClosing(_)
            | Event::SessionClosed(_)
            | Event::InputFailed { .. }
            | Event::BuildReady(_) => {}
        }
        Ok(())
    }
}

#[derive(Debug)]
pub enum Verification {
    Count {
        property: Metric,
        actual: usize,
        expected: usize,
    },
    ConnectionOwners,
    ReceiveBacking,
    EndpointClosure,
    MissingAudit,
    StagingOwners,
    TransportOwners,
    MissingTerminal,
    UnhandedOwner,
    NoExchanges,
    ExtraExchanges,
    NoRequests,
    NoBinding,
    RetainedScenario,
    ResponseError,
    MissingOracle,
    Fairness,

    Unsubmitted(usize),
}

pub struct Observations {
    pub rows: Vec<Entry>,
    pub(crate) sequence: usize,
    pub(crate) close: Option<(ConnKey, audit::Snapshot)>,
}

impl Observations {
    pub fn commits(&self) -> usize {
        self.rows
            .iter()
            .filter(|row| row.order.commit.is_some())
            .count()
    }

    pub fn closed(&self) -> Result<audit::Snapshot, Verification> {
        self.close
            .map(|(_, snapshot)| snapshot)
            .ok_or(Verification::MissingAudit)
    }

    pub(crate) fn verify(
        &self,
        endpoint: &Endpoint,
        expected: usize,
        unseen: usize,
        inputs: impl IntoIterator<Item = (Option<(ConnKey, Id)>, bool)>,
    ) -> Result<(), Verification> {
        use sark_core::life::audit::Capability;

        let required = Capability::REQUEST_BOOK_ENTRIES
            .union(Capability::PRE_ADMISSION_BYTES)
            .union(Capability::PRE_ADMISSION_CHUNKS)
            .union(Capability::REQUEST_READY_NODES)
            .union(Capability::LIVE_TASKS)
            .union(Capability::TASK_COMPLETION_SLOTS)
            .union(Capability::REQUEST_OWNER_BYTES)
            .union(Capability::REQUEST_OWNERS)
            .union(Capability::CONNECTION_READY_ENTRIES)
            .union(Capability::H3_RESPONSE_OWNER_BYTES)
            .union(Capability::TRANSPORT_RESPONSE_OWNER_BYTES);
        let (closed, snapshot) = self.close.ok_or(Verification::MissingAudit)?;
        if !snapshot.is_zero(required) {
            return Err(Verification::ConnectionOwners);
        }
        for (property, actual) in [
            (Metric::EndpointOwners, endpoint.owners),
            (Metric::EndpointBytes, endpoint.bytes),
        ] {
            if actual != 0 {
                return Err(Verification::Count {
                    property,
                    actual,
                    expected: 0,
                });
            }
        }
        for (valid, property) in [
            (
                endpoint.receive_quiescent == Some(true),
                Verification::ReceiveBacking,
            ),
            (
                endpoint.opened && endpoint.audited && endpoint.closed,
                Verification::EndpointClosure,
            ),
        ] {
            if !valid {
                return Err(property);
            }
        }
        if self.rows[..unseen].iter().any(|row| row.observed) {
            return Err(Verification::ExtraExchanges);
        }
        if self.rows.len() == unseen {
            return Err(Verification::NoExchanges);
        }
        let mut linked = 0;
        for (index, ((target, finished), row)) in
            inputs.into_iter().zip(&self.rows).enumerate().skip(unseen)
        {
            let (conn, _) = target.ok_or(Verification::Unsubmitted(index))?;
            if conn != closed {
                return Err(Verification::MissingAudit);
            }
            let settled = row.response.settled;
            for (property, actual, expected) in [
                (Metric::Opened, usize::from(row.order.opened.is_some()), 1),
                (
                    Metric::InputFinished,
                    usize::from(row.order.input.is_some()),
                    usize::from(finished),
                ),
                (Metric::ReservedBytes, row.credit.reserved_bytes, 0),
                (
                    Metric::ReservedChunks,
                    row.credit.reserved_chunks.into_raw() as usize,
                    0,
                ),
                (Metric::OwnerBytes, row.credit.owner_bytes, 0),
                (
                    Metric::OwnerCount,
                    row.credit.owner_count.into_raw() as usize,
                    0,
                ),
                (
                    Metric::ScopeClosed,
                    usize::from(row.order.scope.is_some()),
                    1,
                ),
                (Metric::Retired, usize::from(row.order.retired.is_some()), 1),
                (
                    Metric::TaskEdges,
                    row.tasks.ready + row.tasks.cancelled,
                    usize::from(row.order.task.is_some()),
                ),
                (Metric::CopiedBytes, row.response.ownership.materialized, 0),
            ] {
                if actual != expected {
                    return Err(Verification::Count {
                        property,
                        actual,
                        expected,
                    });
                }
            }
            for (valid, property) in [
                (row.response.staging.is_empty(), Verification::StagingOwners),
                (
                    row.response.transport.is_empty(),
                    Verification::TransportOwners,
                ),
                (row.terminal.is_some(), Verification::MissingTerminal),
                (
                    row.response.linked.logical <= settled.logical
                        && row.response.linked.resident <= settled.resident
                        && row.response.linked.owners <= settled.owners,
                    Verification::UnhandedOwner,
                ),
            ] {
                if !valid {
                    return Err(property);
                }
            }
            linked += usize::from(!row.response.linked.is_empty());
        }
        if linked != expected {
            return Err(Verification::Count {
                property: Metric::Linked,
                actual: linked,
                expected,
            });
        }
        Ok(())
    }
}
