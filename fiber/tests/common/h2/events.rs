use std::{
    cell::Cell,
    fmt,
    time::{Duration, Instant},
};

use dope::{
    core::driver::route::{Identity, KeyTag},
    core::driver::schedule::clock::{Clock, Deadline, Sample},
    core::executor::drive::clock::{Input, Time},
    manifold::network::{
        listener::conn,
        wire::{self, open, terminal},
    },
};
use dope_test::harness::{observe::VecCellExt as _, signals::Progress};
use o3::{
    buffer::{hold, pool},
    depot::array,
};
use sark_core::life::{
    self, audit,
    session::report::{Cause, Event, Scope, Sink},
};
use sark_core::manifold::deadline;
use sark_h2::{conn::Error, server::app::link, stream};

use crate::common::h2::Key;

pub struct Log<'a, 'name>(
    pub &'a Cell<Vec<(&'name str, u64)>>,
    pub &'a mut Vec<String>,
);

pub struct Count<'a, 'name> {
    pub facts: &'a Cell<Vec<(&'name str, u64)>>,
    pub event: &'a str,
}

impl Progress for Count<'_, '_> {
    fn hits(&self) -> u32 {
        let facts = self.facts.take();
        let hits = facts.iter().filter(|event| event.0 == self.event).count() as u32;
        self.facts.set(facts);
        hits
    }
}

#[derive(Clone, Copy)]
pub struct Wait<'a, 'd>(pub Deadline<'d>, pub &'a Cell<Duration>);

impl<'d> Input<'d> for Wait<'_, 'd> {
    type Source = Self;
    type Error = <Deadline<'d> as Input<'d>>::Error;

    fn admit(self, current: Clock<'_, 'd>) -> Result<Self, Self::Error> {
        self.0.admit(current)?;
        Ok(self)
    }
}

impl Time for Wait<'_, '_> {
    const FIXED: bool = true;

    fn sample_at(self, wall: Instant) -> Sample {
        self.0.sample_at(wall)
    }

    fn timeout(self, deadline: Deadline<'_>) -> Duration {
        let duration = self.0.timeout(deadline);
        self.1.set(duration);
        duration
    }

    fn limit(self, timeout: Option<Duration>) -> Option<Duration> {
        self.0.limit(timeout)
    }
}

pub struct Faults<'a, T>(pub &'a mut T);

impl<'d> Sink<conn::Id<'d, KeyTag<0>>, Key, Error> for Faults<'_, Vec<String>> {
    fn report<A: fmt::Debug + ?Sized>(
        &mut self,
        event: Event<'_, conn::Id<'d, KeyTag<0>>, Key, Error, A>,
    ) {
        let (scope, cause) = match event {
            Event::Failure(scope, cause) => (scope, cause),
            Event::Closed(_, close) => {
                assert!(close.owners.is_empty(), "{close:?}");
                return;
            }
        };
        let text = match cause {
            Cause::Deadline(phase) => format!("{phase:?}"),
            Cause::Protocol(error) => format!("{error:?}"),
            Cause::External(error) => format!("{error:?}"),
        };
        match scope {
            Scope::Construction => self.0.push(format!("construction: {text}")),
            Scope::Connection(_) => self.0.push(format!("connection: {text}")),
            Scope::Exchange(call) => {
                assert_eq!(call.connection().index().get(), 0);
                assert_eq!(call.stream().id().into_u32(), 1 + 2 * self.0.len() as u32);
                self.0.push(text);
            }
        }
    }
}

impl<'d> Sink<conn::Id<'d, KeyTag<0>>, Key, Error> for Faults<'_, array::Vec<u32, 2>> {
    fn report<A: fmt::Debug + ?Sized>(
        &mut self,
        event: Event<'_, conn::Id<'d, KeyTag<0>>, Key, Error, A>,
    ) {
        use o3::buffer::storage::{AllocError, BuildError, alloc};

        let expected = match &event {
            Event::Failure(
                Scope::Exchange(call),
                Cause::Protocol(Error::Build(BuildError::Storage(AllocError::Alloc(
                    alloc::Error::Allocation(_),
                )))),
            ) => {
                assert_eq!(call.connection().index().get(), 0);
                self.0.push(call.stream().id().into_u32()).is_ok()
            }
            Event::Failure(..) => false,
            Event::Closed(_, close) => close.owners.is_empty(),
        };
        assert!(expected, "{event:?}");
    }
}

impl<'d, B: fmt::Debug, T> link::Wire<'d, wire::Identity, KeyTag<0>, B> for Faults<'_, T>
where
    Self: Sink<conn::Id<'d, KeyTag<0>>, Key, Error>,
{
    fn open<'w>(&mut self, cause: open::Error<'w, wire::Identity>)
    where
        'd: 'w,
    {
        match *cause.cause() {}
    }

    fn wire<'w>(&mut self, _: conn::Id<'d, KeyTag<0>>, cause: terminal::Error<'w, wire::Identity>)
    where
        'd: 'w,
    {
        match *cause.causes().0 {}
    }

    fn construction(&mut self, cause: B) {
        self.report(Event::Failure(Scope::Construction, Cause::External(&cause)));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Release {
    Credit,
    Owner,
    Terminal,
    Retired,
}

#[derive(Default)]
pub struct Closing {
    pub opened: array::Vec<Key, 5>,
    pub committed_before_fence: bool,
    pub released: Option<array::Vec<(Release, Key), 12>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
    Opened,
    Finished,
    Committed,
    Closed,
    Rejected,
    Retired,
    Expired(deadline::Phase),
}

#[derive(Default)]
pub struct Renewals {
    pub heads: Cell<usize>,
    pub pending: Cell<usize>,
    pub cancelled: Cell<bool>,
    pub guarded: Cell<Option<stream::Id>>,
    pub guard: Cell<Option<Rejection>>,
    pub expired: Cell<Option<(stream::Id, deadline::Phase)>>,
    pub ready: Cell<usize>,
}

pub enum Probe<'a> {
    Close(&'a mut Closing),
    Reject(&'a mut [Option<(Key, Rejection)>; 2]),
    Renew(&'a Renewals, &'a mut [bool]),
    Pressure(&'a [Cell<Option<Rejection>>]),
}

impl<C: Copy> life::Observer<C, Key> for Probe<'_> {
    fn observe(&mut self, event: life::Event<C, Key>) {
        use life::{Event::*, Outcome};

        match self {
            Self::Close(state) => match event {
                ExchangeOpened(id) => assert_eq!(state.opened.push(id.stream()), Ok(())),
                ResponseCommitted { exchange, .. }
                    if state.opened.len() == 4 && state.opened[3] == exchange.stream() =>
                {
                    state.committed_before_fence = true;
                }
                SessionClosing(_) => state.released = Some(array::Vec::default()),
                _ => {
                    let Some(released) = &mut state.released else {
                        return;
                    };
                    let (step, id) = match event {
                        PreAdmissionReleased { exchange, .. } => (Release::Credit, exchange),
                        RequestOwnerScopeClosed(id) => (Release::Owner, id),
                        Terminal { exchange, .. } => (Release::Terminal, exchange),
                        ExchangeRetired(id) => (Release::Retired, id),
                        _ => return,
                    };
                    assert_eq!(released.push((step, id.stream())), Ok(()));
                }
            },
            Self::Reject(streams) => {
                use Rejection::*;

                let (id, before, after) = match event {
                    ExchangeOpened(id) => (id, None, Opened),
                    InputFinished(id) => (id, Some(Opened), Finished),
                    ResponseCommitted { exchange, .. } => (exchange, Some(Finished), Committed),
                    RequestOwnerScopeClosed(id) => (id, Some(Committed), Closed),
                    Terminal {
                        exchange,
                        outcome: Outcome::Rejected,
                    } => (exchange, Some(Closed), Rejected),
                    ExchangeRetired(id) => (id, Some(Rejected), Retired),
                    SessionOpened(_)
                    | SessionEstablished(_)
                    | SessionClosing(_)
                    | SessionClosed(_) => return,
                    _ => panic!("unexpected exchange event on a rejected head"),
                };
                let key = id.stream();
                let slot = &mut streams[key.id().into_u32() as usize / 2];
                assert_eq!(slot.replace((key, after)), before.map(|step| (key, step)));
            }
            Self::Pressure(slots) => {
                use Rejection::*;

                let (id, before, after) = match event {
                    InputFinished(id) => (id, None, Finished),
                    ResponseCommitted { exchange, .. } => (exchange, Some(Finished), Committed),
                    ExchangeDeadlineExpired { exchange, phase } => {
                        let expected = match phase {
                            deadline::Phase::ResponseAdmission => Finished,
                            deadline::Phase::Total => Committed,
                            _ => panic!("wrong deadline {phase:?}"),
                        };
                        (exchange, Some(expected), Expired(phase))
                    }
                    _ => return,
                };
                let slot = &slots[id.stream().id().into_u32() as usize / 2];
                assert_eq!(slot.replace(Some(after)), before);
            }
            Self::Renew(state, reserved) => match event {
                HeadAdmitted(_) => state.heads.set(state.heads.get() + 1),
                ResponseCommitted { exchange, .. }
                    if state.guarded.get() == Some(exchange.stream().id()) =>
                {
                    assert!(state.guard.replace(Some(Rejection::Committed)).is_none());
                }
                TaskPollPending(_) => state.pending.set(state.pending.get() + 1),
                TaskCancelled(_) => state.cancelled.set(true),
                InputFinished(id) if state.guarded.get() == Some(id.stream().id()) => {
                    assert_eq!(
                        state.guard.replace(Some(Rejection::Finished)),
                        Some(Rejection::Committed)
                    );
                }
                Terminal { exchange, outcome }
                    if state.guarded.get() == Some(exchange.stream().id()) =>
                {
                    assert_eq!(outcome, Outcome::Rejected);
                    assert_eq!(
                        state.guard.replace(Some(Rejection::Rejected)),
                        Some(Rejection::Finished)
                    );
                }
                PreAdmissionReserved { exchange, .. } => {
                    let index = exchange.stream().id().into_u32() as usize / 2;
                    if let Some(seen) = reserved.get_mut(index)
                        && !*seen
                    {
                        *seen = true;
                        state.ready.set(state.ready.get() + 1);
                    }
                }
                ExchangeDeadlineExpired { exchange, phase } => {
                    let due = (exchange.stream().id(), phase);
                    assert!(state.expired.replace(Some(due)).is_none());
                }
                _ => {}
            },
        }
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        let started = match self {
            Self::Renew(state, _) => state.heads.get() != 0,
            Self::Pressure(slots) => slots[0].get().is_some(),
            Self::Close(_) | Self::Reject(_) => false,
        };
        assert!(started, "{cause:?}");
    }

    fn audit(&mut self, _: C, state: audit::Snapshot) {
        assert!(state.is_zero(audit::Capability::REQUEST_BOOK_ENTRIES));
    }
}

#[derive(Default)]
pub struct Credit {
    pub reserved: (usize, u32),
    pub released: (usize, u32),
    pub closing: Option<(usize, u32)>,
    pub audit: Option<audit::Snapshot>,
    pub invalid: bool,
}

pub struct CreditLog<'a, O> {
    pub log: O,
    pub state: &'a Cell<Credit>,
}

pub struct PoolLog<'a, 'name> {
    pub log: Log<'a, 'name>,
    pub pool: &'a pool::Pool,
    pub released: &'a Cell<Option<(hold::Charge, usize)>>,
}

impl<'d, ID: Identity> life::Observer<conn::Id<'d, ID>, Key> for PoolLog<'_, '_> {
    fn observe(&mut self, event: life::Event<conn::Id<'d, ID>, Key>) {
        use sark_core::http::owner::{Change, cause};

        if let life::Event::ResponseOwnership(effect) = &event
            && effect.change() == Change::StagingReleased(cause::Staging::Closed)
        {
            self.released
                .set(Some((effect.charge(), self.pool.available())));
        }
        self.log.observe(event);
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        life::Observer::<conn::Id<'d, ID>, Key>::diagnostic(&mut self.log, cause);
    }

    fn audit(&mut self, conn: conn::Id<'d, ID>, state: audit::Snapshot) {
        self.log.audit(conn, state);
    }
}

impl<'d, ID: Identity, O> life::Observer<conn::Id<'d, ID>, Key> for CreditLog<'_, O>
where
    O: life::Observer<conn::Id<'d, ID>, Key>,
{
    fn observe(&mut self, event: life::Event<conn::Id<'d, ID>, Key>) {
        {
            let mut state = self.state.take();
            match &event {
                life::Event::PreAdmissionReserved { bytes, chunks, .. } => {
                    let (bytes, bcarry) = state.reserved.0.overflowing_add(*bytes);
                    let (chunks, ccarry) = state.reserved.1.overflowing_add(chunks.into_raw());
                    state.reserved = (bytes, chunks);
                    state.invalid |= bcarry || ccarry;
                }
                life::Event::PreAdmissionReleased { bytes, chunks, .. } => {
                    let (bytes, bcarry) = state.released.0.overflowing_add(*bytes);
                    let (chunks, ccarry) = state.released.1.overflowing_add(chunks.into_raw());
                    state.released = (bytes, chunks);
                    state.invalid |= bcarry || ccarry;
                }
                life::Event::SessionClosing(_) => {
                    let (bytes, bborrow) = state.reserved.0.overflowing_sub(state.released.0);
                    let (chunks, cborrow) = state.reserved.1.overflowing_sub(state.released.1);
                    state.closing = Some((bytes, chunks));
                    state.invalid |= bborrow || cborrow;
                }
                _ => {}
            }
            self.state.set(state);
        }
        self.log.observe(event);
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        life::Observer::<conn::Id<'d, ID>, Key>::diagnostic(&mut self.log, cause);
    }

    fn audit(&mut self, conn: conn::Id<'d, ID>, snapshot: audit::Snapshot) {
        let mut state = self.state.take();
        state.audit = Some(snapshot);
        self.state.set(state);
        self.log.audit(conn, snapshot);
    }
}

impl<'d, ID: Identity> life::Observer<conn::Id<'d, ID>, Key> for Log<'_, '_> {
    fn observe(&mut self, event: life::Event<conn::Id<'d, ID>, Key>) {
        use sark_core::life::{Event, Outcome};

        let fact = match event {
            Event::SessionOpened(_) => ("session-opened", u64::MAX),
            Event::SessionEstablished(_) => ("session-established", u64::MAX),
            Event::ExchangeOpened(exchange) => ("exchange-opened", exchange.stream().identity()),
            Event::HeadAdmitted(exchange) => ("head-admitted", exchange.stream().identity()),
            Event::PreAdmissionReserved { exchange, .. } => {
                ("pre-admission-reserved", exchange.stream().identity())
            }
            Event::PreAdmissionReleased { exchange, .. } => {
                ("pre-admission-released", exchange.stream().identity())
            }
            Event::RequestOwnerAcquired { exchange, .. } => {
                ("request-owner-acquired", exchange.stream().identity())
            }
            Event::RequestOwnerScopeClosed(exchange) => {
                ("request-owner-scope-closed", exchange.stream().identity())
            }
            Event::InputFinished(exchange) => ("input-finished", exchange.stream().identity()),
            Event::InputFailed { exchange, cause } => {
                self.1.push(format!("{cause:?}"));
                ("input-failed", exchange.stream().identity())
            }
            Event::BuildReady(exchange) => ("build-ready", exchange.stream().identity()),
            Event::TaskAdmitted(exchange) => ("task-admitted", exchange.stream().identity()),
            Event::TaskPollPending(exchange) => ("task-poll-pending", exchange.stream().identity()),
            Event::TaskPollReady(exchange) => ("task-poll-ready", exchange.stream().identity()),
            Event::TaskCancelled(exchange) => ("task-cancelled", exchange.stream().identity()),
            Event::ExchangeDeadlineExpired { exchange, .. } => {
                ("exchange-deadline-expired", exchange.stream().identity())
            }
            Event::ResponseCommitted { exchange, .. } => {
                ("response-committed", exchange.stream().identity())
            }
            Event::ResponseBodyCopied { exchange, .. } => {
                ("response-body-copied", exchange.stream().identity())
            }
            Event::ResponseOwnership(effect) => {
                use sark_core::http::owner::{Change, cause};

                let exchange = *effect.key();
                let kind = match effect.change() {
                    Change::StagingAcquired(
                        cause::Acquire::Committed
                        | cause::Acquire::Split
                        | cause::Acquire::StreamChunk,
                    ) => "response-staging-acquired",
                    Change::Handoff => "response-handoff",
                    Change::StagingReleased(cause::Staging::Buffered) => {
                        "response-staging-buffered"
                    }
                    Change::StagingReleased(
                        cause::Staging::TransportAccepted
                        | cause::Staging::Reset
                        | cause::Staging::Closed
                        | cause::Staging::PeerRetired,
                    ) => "response-staging-released",
                    Change::TransportReleased(
                        cause::Transport::Sent
                        | cause::Transport::Acked
                        | cause::Transport::Stopped
                        | cause::Transport::Reset
                        | cause::Transport::Closed
                        | cause::Transport::PeerRetired,
                    ) => "response-transport-released",
                };
                (kind, exchange.stream().identity())
            }
            Event::Terminal { exchange, .. } => ("terminal", exchange.stream().identity()),
            Event::ExchangeRetired(exchange) => ("exchange-retired", exchange.stream().identity()),
            Event::SessionClosing(_) => ("session-closing", u64::MAX),
            Event::SessionClosed(_) => ("session-closed", u64::MAX),
        };
        let mut facts = self.0.take();
        match event {
            Event::Terminal {
                outcome: Outcome::Cancelled,
                ..
            } => facts.push(("exchange-cancelled", fact.1)),
            Event::Terminal {
                outcome: Outcome::Rejected,
                ..
            } => facts.push(("exchange-rejected", fact.1)),
            _ => {}
        }
        facts.push(fact);
        self.0.set(facts);
    }

    fn diagnostic<E: fmt::Debug>(&mut self, cause: &E) {
        self.1.push(format!("{cause:?}"));
        self.0.push(("diagnostic", u64::MAX));
    }

    fn audit(&mut self, conn: conn::Id<'d, ID>, _: audit::Snapshot) {
        let mut facts = self.0.take();
        facts.push(("audit", conn.index().into_usize() as u64));
        self.0.set(facts);
    }
}
