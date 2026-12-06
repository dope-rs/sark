use std::{cell::Cell, fmt};

use dope_test::harness::{observe::VecCellExt as _, signals::LocalGateRef};
use o3::buffer::hold;
use sark_core::life::{self, audit};

#[derive(Clone, Copy)]
pub struct Log<'a, T>(
    pub &'a Cell<Vec<T>>,
    pub &'a Cell<Option<audit::Snapshot>>,
    pub &'a Cell<Vec<String>>,
);

pub trait Recorded: Sized {
    fn select<C: Copy>(event: life::Event<C, u64>) -> Option<Self>;

    fn has_debt(state: audit::Snapshot) -> bool {
        !state.is_zero(OWNERS)
    }
}

impl<C: Copy, T: Recorded> life::Observer<C, u64> for Log<'_, T> {
    fn observe(&mut self, event: life::Event<C, u64>) {
        if let Some(fact) = T::select(event) {
            self.0.push(fact);
        }
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        self.2.push(format!("{cause:?}"));
    }

    fn audit(&mut self, _: C, state: audit::Snapshot) {
        if T::has_debt(state) && self.1.get().is_none() {
            self.1.set(Some(state));
        }
    }
}

type Counts = (usize, u32);

pub struct Reservation<'a, O> {
    observer: O,
    ready: LocalGateRef<'a>,
    closed: LocalGateRef<'a>,
    reserved: Counts,
    released: Counts,
    failed: &'a Cell<Option<(Counts, Counts)>>,
}

impl<'a, O> Reservation<'a, O> {
    pub fn new(
        observer: O,
        ready: LocalGateRef<'a>,
        closed: LocalGateRef<'a>,
        failed: &'a Cell<Option<(Counts, Counts)>>,
    ) -> Self {
        Self {
            observer,
            ready,
            closed,
            reserved: (0, 0),
            released: (0, 0),
            failed,
        }
    }
}

impl<C: Copy, S: Copy, O: life::Observer<C, S>> life::Observer<C, S> for Reservation<'_, O> {
    fn observe(&mut self, event: life::Event<C, S>) {
        let reserved = matches!(&event, life::Event::PreAdmissionReserved { .. });
        match &event {
            life::Event::PreAdmissionReserved { bytes, chunks, .. } => {
                self.reserved.0 += bytes;
                self.reserved.1 += chunks.into_raw();
            }
            life::Event::PreAdmissionReleased { bytes, chunks, .. } => {
                self.released.0 += bytes;
                self.released.1 += chunks.into_raw();
            }
            life::Event::ExchangeRetired(_) => {
                if self.reserved != self.released && self.failed.get().is_none() {
                    self.failed.set(Some((self.reserved, self.released)));
                }
            }
            life::Event::SessionClosed(_) => self.closed.hit(),
            _ => {}
        }
        self.observer.observe(event);
        if reserved {
            if (self.reserved.0 == 0 || self.released != (0, 0)) && self.failed.get().is_none() {
                self.failed.set(Some((self.reserved, self.released)));
            }
            self.ready.hit();
        }
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        self.observer.diagnostic(cause);
    }

    fn audit(&mut self, conn: C, state: audit::Snapshot) {
        self.observer.audit(conn, state);
    }
}

/// Fills an ingress page so the unfinished request owns pre-admission credit.
pub const PENDING: [&[u8]; 3] = [
    b"POST /body HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n4000\r\n",
    &[b'a'; 16 * 1024],
    b"\r\n",
];

pub const MALFORMED_CHUNK: &[u8] = b"z\r\n";

pub const REJECTED_REQUESTS: [(&[u8], &[u8]); 6] = [
    (b"GET /ping HTTP/1.1\r", b"X\r\nHost: local\r\n\r\n"),
    (b"GET /ping H\r", b"X"),
    (
        b"GET /ping HTTP/1.1\r\nHost: local\r\nContent-Length: ",
        b"invalid\r\n\r\n",
    ),
    (b"GET /ping HTTP/1.1\r\nX-Trace: pending", b"\r\n\r\n"),
    (
        b"GET /ping HTTP/1.1\r\nHost: local\r\nContent-Length: ",
        b"1\r\n\r\nx",
    ),
    (
        b"POST /body HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n",
        MALFORMED_CHUNK,
    ),
];

pub const OWNERS: audit::Capability = audit::Capability::PRE_ADMISSION_BYTES
    .union(audit::Capability::PRE_ADMISSION_CHUNKS)
    .union(audit::Capability::REQUEST_OWNERS)
    .union(audit::Capability::RESPONSE_STAGING_OWNER_BYTES);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Identity {
    Opened(u64),
    Committed(u64),
    Handoff(u64, hold::Charge),
    StagingReleased(u64),
    Released(u64, hold::Charge),
    Retired(u64),
    Closed,
}

impl Recorded for Identity {
    fn select<C: Copy>(event: life::Event<C, u64>) -> Option<Self> {
        use sark_core::life::Event;
        use sark_http::owner::Change;

        Some(match event {
            Event::ExchangeOpened(exchange) => Identity::Opened(exchange.stream()),
            Event::ResponseCommitted { exchange, .. } => Identity::Committed(exchange.stream()),
            Event::ResponseOwnership(effect) => match effect.change() {
                Change::StagingAcquired(_) => return None,
                Change::Handoff => Identity::Handoff(effect.key().stream(), effect.charge()),
                Change::StagingReleased(_) => Identity::StagingReleased(effect.key().stream()),
                Change::TransportReleased(_) => {
                    Identity::Released(effect.key().stream(), effect.charge())
                }
            },
            Event::ExchangeRetired(exchange) => Identity::Retired(exchange.stream()),
            Event::SessionClosed(_) => Identity::Closed,
            _ => return None,
        })
    }
}

impl Recorded for &str {
    fn select<C: Copy>(event: life::Event<C, u64>) -> Option<Self> {
        use sark_http::owner::Change;

        Some(match event {
            life::Event::SessionOpened(_) => "session-opened",
            life::Event::SessionEstablished(_) => "session-established",
            life::Event::ExchangeOpened(_) => "exchange-opened",
            life::Event::HeadAdmitted(_) => "head-admitted",
            life::Event::PreAdmissionReserved { .. } => "pre-admission-reserved",
            life::Event::PreAdmissionReleased { .. } => "pre-admission-released",
            life::Event::RequestOwnerAcquired { .. } => "request-owner-acquired",
            life::Event::RequestOwnerScopeClosed(_) => "request-owner-scope-closed",
            life::Event::InputFinished(_) => "input-finished",
            life::Event::ResponseCommitted { .. } => "response-committed",
            life::Event::ResponseOwnership(effect) => match effect.change() {
                Change::StagingAcquired(_) => return None,
                Change::Handoff => "response-handoff",
                Change::StagingReleased(_) => return None,
                Change::TransportReleased(_) => "response-transport-released",
            },
            life::Event::Terminal { .. } => "terminal",
            life::Event::ExchangeRetired(_) => "exchange-retired",
            life::Event::SessionClosed(_) => "session-closed",
            _ => return None,
        })
    }
}
