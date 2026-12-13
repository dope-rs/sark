use dope::core::dope_sys::io::reactor::event::Report;
use std::{iter, num};

use dope::core::driver::schedule::clock::timer::delay;
use o3::{alloc, buffer::storage::range};
use sark_core::http::field::{self, metadata::block};
use sark_core::life::{Outcome, exchange};
use sark_h3::qpack::stream::Error;
use sark_h3::{conn, conn::options, manifold};
mod charge;
pub mod ledger;
pub mod request;
use std::{cell, cell::Cell, net, rc, rc::Rc, time::Instant};

use crate::common::Reported;
use crate::common::h3::sessions::{self, ConfigError};
use crate::common::{
    chunks,
    h3::{apps::StoragePlan, proof::request::Spec},
};
use dope::core::Errno;
use dope::core::dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed};
use dope::core::driver::route::{KeyTag, Route, Tag};
use dope::{
    core::{
        driver::result::SubmitError,
        executor::{self, session},
        io::datagram::ReceiveError,
    },
    manifold::network::datagram::RejectCause,
};
use dope_quic::conn::life::options::Options;
use dope_quic::runtime::endpoint::{config::Config, server::Plan};
use dope_quic::rustls::ServerConfig;
use dope_quic::{
    conn::{id, life::tls::clients::Authority, output::transmit, stream},
    errors,
    proto::param,
    wire::stream::Id,
};
use dope_test::{
    harness::{observe::VecCellExt as _, peer, signals::Progress},
    turn,
};
use ledger::{Entry, Observations, Verification};

pub(crate) const LISTENER: u8 = 17;

pub(crate) const DIALER: u8 = 18;

pub const RAW_INPUT: &[u8] = b"raw-owner-across-h3-wake";

pub const JSON_INPUT: &[u8] = br#"{"value":"json-owner-across-h3-wake"}"#;

pub const NESTED_JSON_INPUT: &[u8] = br#"{"items":[{"id":1,"value":"first-owner","tags":["nested","owner"]},{"id":2,"value":"second-owner","tags":["nested","owner"]}],"featured":{"id":3,"value":"featured-owner","tags":["nested","owner"]}}"#;

pub(crate) const LARGE_JSON_LEN: usize = 64 * 1024;

pub const LARGE_JSON_INPUT: &[u8; LARGE_JSON_LEN] = &large_json_input();

pub const SEGMENTED_FIRST: &[u8] = b"first-segment";

pub(crate) const SEGMENTED_SECOND: &[u8] = b"second-segment";

pub const SEGMENTED_INPUT: &[u8] = b"first-segmentsecond-segment";

const fn large_json_input() -> [u8; LARGE_JSON_LEN] {
    let mut input = [b' '; LARGE_JSON_LEN];
    let head = b"{\"value\":1}";
    let mut index = 0;
    while index < head.len() {
        input[index] = head[index];
        index += 1;
    }
    input
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Dispatch {
    Established,
    Initial,
    AfterCancellation,
    AfterFailure,
    AfterGoAway,
    AfterResponse,
    Tail(usize),
}

pub(crate) struct Connect {
    pub(crate) slot: usize,
    pub(crate) peer: net::SocketAddr,
    pub(crate) authority: Authority,
    pub(crate) params: param::Set,
    pub(crate) initial_dcid: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelAction {
    RequestCancelled,
    StopSending,
    Qpack,
    QpackLateInsert,
    QpackAcknowledgment,
    QpackIncrement,
    KeyClose,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Readiness {
    Sent,
    ClientOpened,
    ExchangeOpened,
    HeadAdmitted,
    TaskPollPending,
    Retained(usize),
    TaskPollReady(usize),
    StreamPending,
    Parked,
    Refused,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Cancellation {
    pub action: CancelAction,
    pub readiness: Readiness,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConnKey {
    pub(crate) index: u32,
    pub(crate) generation: u32,
}

pub(crate) fn connection_key<I: Copy, const ID: u8>(handle: id::Handle<I, ID>) -> ConnKey {
    ConnKey {
        index: handle.index(),
        generation: handle.generation(),
    }
}

pub struct Proof<'a> {
    pub(crate) requests: Vec<Spec<'a>>,
    pub replies: Replies,
    pub facts: Observations,
    pub cancel: Cancel,
    pub network: Network,
    pub stream: Rc<chunks::Trace>,
}

/// Keeps the coupled proof borrowed while failure reporting stays independent.
pub(crate) struct Shared<'a> {
    proof: cell::RefCell<Proof<'a>>,
    pub(crate) failures: Rc<Failures>,
}

impl<'a> Shared<'a> {
    pub(crate) fn new(proof: Proof<'a>) -> Self {
        Self {
            failures: Rc::clone(&proof.network.failures),
            proof: cell::RefCell::new(proof),
        }
    }

    pub(crate) fn read(&self) -> Result<cell::Ref<'_, Proof<'a>>, Failure> {
        self.proof.try_borrow().map_err(Failure::Borrow)
    }

    pub(crate) fn write(&self) -> Result<cell::RefMut<'_, Proof<'a>>, Failure> {
        self.proof.try_borrow_mut().map_err(Failure::BorrowMut)
    }

    pub(crate) fn into_inner(self) -> Proof<'a> {
        self.proof.into_inner()
    }

    pub(crate) fn fail(&self, error: Failure) {
        self.failures.fail(error);
    }

    pub(crate) fn reject(&self) {
        match self.write() {
            Ok(mut proof) => proof.network.reject(),
            Err(error) => self.fail(error),
        }
    }
}

#[derive(Default)]
pub(crate) struct Failures {
    pub(crate) values: cell::Cell<Vec<Failure>>,
    pub(crate) done: Cell<bool>,
}

impl Failures {
    pub(crate) fn record(&self, error: Failure) {
        self.values.push(error);
    }

    fn fail(&self, error: Failure) {
        self.record(error);
        self.done.set(true);
    }

    pub(crate) fn try_wait<'d>(
        &self,
        app: &mut session::App<
            '_,
            '_,
            'd,
            impl executor::raw::App<'d>,
            impl Report<Event = crate::common::Reported>,
            impl executor::Startup,
        >,
    ) -> Result<(), turn::Run> {
        turn::TEST.try_wait(app, self, 1)
    }
}

impl Progress for Failures {
    fn hits(&self) -> u32 {
        u32::from(self.done.get())
    }
}

pub struct Replies {
    pub streams: Vec<Option<(ConnKey, Id)>>,
    pub(crate) bodies: Vec<Vec<u8>>,
    slots: Vec<Option<usize>>,
    pub(crate) error_ok: Vec<bool>,
    pub(crate) finished: Vec<bool>,
    pub completion_order: Vec<usize>,
}

impl Replies {
    /// Index this connection's client-bidirectional streams in dispatch order.
    pub(crate) fn register(
        &mut self,
        slot: usize,
        conn: ConnKey,
        stream: Id,
    ) -> Result<(), Failure> {
        let index = usize::try_from(stream.number()).map_err(Failure::Index)?;
        let entry = self
            .slots
            .get_mut(index)
            .ok_or(Failure::UnknownStream(stream))?;
        if entry.is_some() || self.streams[slot].is_some() {
            return Err(Failure::RepeatedStream(stream));
        }
        *entry = Some(slot);
        self.streams[slot] = Some((conn, stream));
        Ok(())
    }
}

impl CancelAction {
    pub fn decoder(self, stream: Id) -> Option<Error> {
        match self {
            Self::QpackIncrement => Some(Error::IncrementBeyondTable {
                known: 0,
                increment: 1,
                inserted: 0,
            }),
            Self::QpackAcknowledgment => Some(Error::UnknownSection {
                stream_id: stream.get(),
            }),
            _ => None,
        }
    }
}

pub struct Cancel {
    pub(crate) request: Option<Cancellation>,
    pub(crate) ready: bool,
    pub issued: bool,
    pub retired: bool,
    pub(crate) feedback: Option<usize>,
    pub followup: bool,
    pub dropped: rc::Rc<cell::Cell<usize>>,
}

pub struct Network {
    pub retried: bool,
    pub goaway: Option<u64>,
    pub(crate) protocol: options::Config,
    pub(crate) connect: Vec<Connect>,
    pub(crate) endpoint: Endpoint,
    pub(crate) failures: Rc<Failures>,
    pub(crate) rejected: usize,
    pub(crate) deadline: Instant,
}

#[derive(Debug, Default)]
pub(crate) struct Endpoint {
    pub(crate) owners: usize,
    pub(crate) bytes: usize,
    pub(crate) receive_quiescent: Option<bool>,
    pub(crate) opened: bool,
    pub(crate) audited: bool,
    pub(crate) closed: bool,
}

impl Endpoint {
    pub(crate) const ROUTES: [Route; 2] = [
        <KeyTag<LISTENER> as Tag>::ROUTE,
        <KeyTag<DIALER> as Tag>::ROUTE,
    ];

    pub(crate) fn reclaimed(events: &[Reported]) -> Result<(), sessions::Error<'_>> {
        use sessions::Error;
        let routes = Self::ROUTES;
        if events
            .iter()
            .filter(|event| {
                !matches!(event,
                    Reclaimed::RecvRoute { target, result: Ok(_), flow: Flow::More }
                    if routes.contains(&target.route())
                )
            })
            .count()
            != routes.len()
            || routes.iter().any(|route| {
                events.iter().filter(|event| matches!(event,
                Reclaimed::RecvRoute { target, result: Err(Errno::CANCELED), flow: Flow::Last }
                if target.route() == *route
            )).count() != 1
            })
        {
            return Err(Error::Reclaimed(events));
        }
        Ok(())
    }
}

impl Network {
    pub(crate) fn limits(
        streams: u64,
        segments: usize,
        send: Option<num::NonZero<usize>>,
    ) -> Result<Options, ConfigError> {
        let params = param::Set::builder()
            .idle_ms(30_000)
            .initial_data(1 << 20)
            .local_bidi(1 << 20)
            .remote_bidi(1 << 20)
            .stream_uni(1 << 20)
            .bidi_count(streams)
            .uni_count(8)
            .try_build()
            .map_err(ConfigError::Params)?;
        use dope_quic::conn::life::options::Config;
        let mut options = Config::default();
        options.path.params = params;
        options.streams.receive_segments = options.streams.receive_segments.max(segments);
        if let Some(limit) = send {
            options.streams.max_send_bytes = limit.get();
        }
        Options::try_from(options).map_err(ConfigError::Options)
    }

    pub(crate) fn plain<'g>(
        (address, port): (net::SocketAddr, net::UdpSocket),
        tls: ServerConfig,
        options: Options,
        endpoint: Config,
    ) -> Result<(Plan<'g, LISTENER>, net::UdpSocket), sessions::Error<'g>> {
        use sessions::Error;
        let plan = Plan::new(address, tls, options, endpoint).map_err(Error::Endpoint)?;
        Ok((plan, port))
    }
}

impl Proof<'_> {
    pub fn stream_count(&self, polls: usize, drops: usize) {
        assert_eq!(self.stream.polls.get(), polls);
        assert_eq!(self.stream.drops.get(), drops);
        assert!(!self.stream.moved.get());
    }

    pub fn is_immediate(&self, slot: usize) -> bool {
        self.facts.rows[slot].is_immediate()
    }

    pub fn exchange(&self, slot: usize) -> Option<exchange::Id<ConnKey, Id>> {
        self.replies.streams[slot].map(|(conn, stream)| exchange::Id::new(conn, stream))
    }

    pub fn is_pre_task(&self, slot: usize, head: bool, outcome: Outcome) -> bool {
        let row = &self.facts.rows[slot];
        row.order.head.is_some() == head
            && row.order.task.is_none()
            && row.terminal == Some(outcome)
    }
}

impl<'a> Proof<'a> {
    pub(crate) fn responses(&self) -> Result<(), sessions::Error<'_>> {
        use sessions::Error;
        for (slot, request) in self.requests.iter().enumerate() {
            match request.expect.body {
                Some(body) => {
                    if self.facts.rows[slot].reply.status_ok != Some(true)
                        || !self.replies.finished[slot]
                        || self.replies.bodies[slot] != body
                    {
                        return Err(Error::Response {
                            slot,
                            actual: &self.replies.bodies[slot],
                            expected: body,
                        });
                    }
                }
                None if request.expect.error.is_some() || request.expect.connection_closed => {
                    if !self.replies.error_ok[slot] || !self.replies.finished[slot] {
                        return Err(Error::Verification(Verification::ResponseError));
                    }
                }
                None if self.cancel.request.is_none() => {
                    return Err(Error::Verification(Verification::MissingOracle));
                }
                None => {}
            }
        }
        Ok(())
    }
    pub(crate) fn verify(
        &self,
        linked: usize,
        ahead: Option<usize>,
        observed: bool,
    ) -> Result<(), sessions::Error<'_>> {
        use sessions::Error;
        let errors = self.network.failures.values.take();
        if !errors.is_empty() {
            return Err(Error::Fixture(errors));
        }
        if self.network.rejected != 0 {
            return Err(Error::Verification(Verification::Count {
                property: Metric::RejectedPeers,
                actual: self.network.rejected,
                expected: 0,
            }));
        }
        self.responses()?;
        if let Some(slot) = ahead {
            let order = &self.replies.completion_order;
            if !order
                .iter()
                .position(|item| *item == slot)
                .is_some_and(|position| position + 1 < order.len())
            {
                return Err(Error::Verification(Verification::Fairness));
            }
        }
        if !observed {
            return if self.facts.sequence == 0 && self.facts.close.is_none() {
                Ok(())
            } else {
                Err(Error::Proof(Failure::Scenario(
                    "quiet lifecycle events".to_owned(),
                )))
            };
        }
        let unseen = usize::from(self.cancel.request.is_some_and(|cancel| {
            cancel.readiness == Readiness::Sent && cancel.action != CancelAction::StopSending
        }));
        self.facts
            .verify(
                &self.network.endpoint,
                linked,
                unseen,
                self.requests
                    .iter()
                    .zip(&self.replies.streams)
                    .map(|(request, stream)| (*stream, request.expect.input_finished)),
            )
            .map_err(Error::Verification)?;
        Ok(())
    }

    pub(crate) fn storage(&self) -> StoragePlan {
        StoragePlan {
            cancel_dropped: Rc::clone(&self.cancel.dropped),
            errors: Rc::clone(&self.network.failures),
            stream: Rc::clone(&self.stream),
        }
    }

    pub(crate) fn new(
        requests: Vec<Spec<'a>>,
        deadline: Instant,
        cancel: Option<Cancellation>,
    ) -> Self {
        let count = requests.len();
        Self {
            requests,
            stream: Rc::new(chunks::Trace::default()),
            replies: Replies {
                streams: vec![None; count],
                bodies: iter::repeat_with(Vec::new).take(count).collect(),
                slots: vec![None; count],
                error_ok: vec![false; count],
                finished: vec![false; count],
                completion_order: Vec::with_capacity(count),
            },
            facts: Observations {
                rows: iter::repeat_with(Entry::default).take(count).collect(),
                sequence: 0,
                close: None,
            },
            cancel: Cancel {
                request: cancel,
                ready: cancel.is_some_and(|cancel| cancel.readiness == Readiness::ClientOpened),
                issued: false,
                retired: false,
                feedback: cancel
                    .is_some_and(|cancel| cancel.action == CancelAction::QpackLateInsert)
                    .then_some(0),
                followup: false,
                dropped: Rc::new(Cell::new(0)),
            },
            network: Network {
                retried: false,
                goaway: None,
                protocol: options::Config {
                    protocol: options::Protocol {
                        extended_connect: block::Connect::Enabled,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                connect: Vec::new(),
                endpoint: Endpoint::default(),
                failures: Rc::new(Failures::default()),
                rejected: 0,
                deadline,
            },
        }
    }

    pub(crate) fn slot(&self, conn: ConnKey, stream: Id) -> Option<usize> {
        let index = usize::try_from(stream.number()).ok()?;
        let slot = self.replies.slots.get(index).copied().flatten()?;
        (self.replies.streams[slot] == Some((conn, stream))).then_some(slot)
    }

    pub(crate) fn tail(&mut self, slot: usize) -> Result<Option<(Id, request::Data<'a>)>, Failure> {
        let request = self.requests[slot];
        if !request.data.defer_tail || self.facts.rows[slot].reply.tails_sent {
            return Ok(None);
        }
        let Some((split, (_, stream))) = request.data.split.zip(self.replies.streams[slot]) else {
            return Ok(None);
        };
        let bytes = request.data.bytes.get(split..).ok_or(Failure::Split {
            length: request.data.bytes.len(),
            at: split,
        })?;
        self.facts.rows[slot].reply.tails_sent = true;
        Ok(Some((
            stream,
            request::Data {
                bytes,
                ..request.data
            },
        )))
    }

    pub(crate) fn stop_done(&mut self) {
        if self.replies.finished.iter().all(|finished| *finished) {
            self.network.failures.done.set(true);
        }
    }

    pub(crate) fn fail(&mut self, error: Failure) {
        self.network.failures.fail(error);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.issued && self.cancel.retired
    }

    pub(crate) fn has_failed(&self) -> bool {
        let failures = self
            .requests
            .iter()
            .enumerate()
            .filter_map(|(slot, request)| {
                (matches!(request.dispatch, Dispatch::Established | Dispatch::Initial)
                    && request.expect.error.is_some())
                .then_some(slot)
            });
        let mut found = false;
        for slot in failures {
            found = true;
            if !self.replies.error_ok[slot] || !self.replies.finished[slot] {
                return false;
            }
        }
        found
    }
}

impl Network {
    pub(crate) fn reject(&mut self) {
        match self.rejected.checked_add(1) {
            Some(count) => self.rejected = count,
            None => self
                .failures
                .record(Failure::Counter(Metric::RejectedPeers, self.rejected, 1)),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Metric {
    LogicalBytes,
    Owners,
    ResidentBytes,
    ReservedBytes,
    ReservedChunks,
    OwnerBytes,
    OwnerCount,
    CopiedBytes,
    EndpointOwners,
    EndpointBytes,
    Opened,
    ScopeClosed,
    Retired,
    TaskEdges,
    Linked,
    InputFinished,
    RejectedPeers,
    RequestSlots,
    OutgoingBytes,
    Segments,
    NestedItems,
    ConnectionOrder,
    OwnerAcquire,
    BytesAcquire,
    OwnerRelease,
    BytesRelease,
}

#[derive(Debug)]
pub enum Failure {
    Ledger(ledger::Error),
    UnknownStream(Id),
    RepeatedStream(Id),
    MissingTail(usize),
    RepeatedAudit,
    Params(param::Error),
    Allocation(alloc::Error),
    Borrow(cell::BorrowError),
    BorrowMut(cell::BorrowMutError),
    Field(field::Error),
    Range(range::Error),
    Scenario(String),
    Receive(manifold::Error),
    Socket(ReceiveError),
    Peer(peer::Error),
    Transmit(transmit::Error),
    Rejected(RejectCause),
    Submit(SubmitError),
    Flush(manifold::Error),
    Send(conn::Error),
    Session(options::Error),
    Connect(errors::Connect),
    Access(errors::Access),
    Stream(stream::Error),
    Index(num::TryFromIntError),
    Counter(Metric, usize, usize),
    Sleep(delay::Error),
    Guard {
        method: Vec<u8>,
        path: Option<Vec<u8>>,
    },
    Segments([Option<Vec<u8>>; 2]),
    Owner {
        before: usize,
        after: usize,
    },
    Value(u64),
    Coalesced,
    SavedOccupied,
    SavedMissing,
    DuplexInput,
    DuplexFinish,
    DuplexActivate,
    Tag(Option<Vec<u8>>),
    Route {
        team: Vec<u8>,
        user: Vec<u8>,
    },
    Split {
        length: usize,
        at: usize,
    },
}

impl From<field::Error> for Failure {
    fn from(error: field::Error) -> Self {
        Self::Field(error)
    }
}
