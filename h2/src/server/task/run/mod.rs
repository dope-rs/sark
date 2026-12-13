mod book;
mod incoming;
mod opening;
mod queued;
mod requests;
mod select;
mod streams;
mod worker;

use crate::server::task::WORK_LANES;
pub use book::Book;
pub use incoming::Incoming;
pub use opening::Opening;
pub use queued::Queued;
pub use requests::Requests;
pub use select::Select;
pub use streams::Streams;
pub use worker::Worker;

pub trait Fallback {
    fn is_route(path: &[u8]) -> bool;
}

use crate::{
    conn::event,
    frame::numbers,
    server::{
        self,
        app::respond,
        lane::Plan,
        task::{Connection, registry},
    },
};
use dope::core::driver::schedule::{app::Work, clock, ready};
use o3::depot::map::keyed::exact;
use sark_core::{
    body::credit,
    http::{
        field::{date, metadata::section::rules},
        owner::cause,
    },
    life::{
        self, Mode as _, exchange, mode,
        session::report::{Report, Scope},
    },
    manifold::{
        deadline::{control::Transitions, timeline::Transition},
        lane,
        stream::Boundary,
        task::Quota,
    },
};

/// Borrowed resources for one application admission turn.
pub struct Turn<'meta, 'work, 'd, X: lane::Spec<'d>, C = server::Config> {
    pub owner: X::Conn,
    pub limits: &'meta C,
    pub work: Work<'work, 'd>,
    pub now: clock::Moment<'d>,
    pub clock: &'meta date::Sampled,
    pub wake: ready::Target<'d>,
    pub mode: &'meta mut X::Mode,
    pub report: &'meta mut X::Report,
}

impl<'d, X: Plan<'d>> Turn<'_, '_, 'd, X> {
    pub(in crate::server) fn exchange(
        &mut self,
        call: exchange::Id<X::Conn, crate::Key>,
    ) -> Exchange<'_, X::Conn, X::Mode, X::Report> {
        Exchange {
            call,
            mode: self.mode,
            report: self.report,
        }
    }

    pub(in crate::server::task) fn can_reply(&self, carrier: &Connection<'d, X::Fields>) -> bool {
        let protocol = carrier.protocol();
        protocol.queued() < self.limits.max_outbound_bytes && protocol.is_idle()
    }

    pub(in crate::server::task) fn reply_ready(&mut self, key: crate::Key) {
        if let Some(observer) = self.mode.observer() {
            Transitions::transition(observer, key, Transition::ResponseReady);
        }
    }

    pub(in crate::server::task) fn observe_head(
        &mut self,
        key: crate::Key,
        boundary: Boundary,
        admitted: bool,
    ) {
        let call = exchange::Id::new(self.owner, key);
        if admitted {
            self.mode.observe(life::Event::HeadAdmitted(call));
        }
        if boundary == Boundary::End {
            self.mode.observe(life::Event::InputFinished(call));
        }
    }
}

pub(in crate::server) struct Exchange<'a, C: Copy, M, P> {
    pub call: exchange::Id<C, crate::Key>,
    pub mode: &'a mut M,
    pub report: &'a mut P,
}

pub trait Family<'d> {
    type Incoming<O: credit::Origin>: Reset<'d, O>;
}

pub trait Reset<'d, O: credit::Origin>: Incoming<'d> {
    fn release(self) -> credit::Release<O>;

    fn reset<C: Copy, F, E, M, const LOCAL: bool, const CLOSED: bool>(
        input: Self,
        ledger: &mut credit::Ledger<'_, O>,
        carrier: &mut Connection<'d, F, E>,
        owner: C,
        key: crate::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) -> Result<(), credit::Error>
    where
        F: rules::Policy,
        E: event::Evidence,
        M: life::Mode<C, crate::Key>;
}

pub struct Batch<'a, 'row, 'meta, 'work, 'd, I, O: credit::Origin, X: Plan<'d>, T> {
    pub book: &'a mut Book<'row, I, O, WORK_LANES>,
    pub native: &'a mut Connection<'d, X::Fields>,
    pub turn: &'a mut Turn<'meta, 'work, 'd, X>,
    pub table: &'a mut registry::Table,
    pub index: &'a mut exact::Table<crate::Key, T>,
    pub sent: bool,
}

pub struct Input<'a, 'account, 'meta, 'work, 'd, R, O: credit::Origin, X: Plan<'d>> {
    pub row: R,
    pub ledger: &'a mut credit::Ledger<'account, O>,
    pub native: &'a mut Connection<'d, X::Fields, X::Evidence>,
    pub turn: &'a mut Turn<'meta, 'work, 'd, X>,
}

pub trait Marker<const END: bool>: Sized {
    const VALUE: Self;
}

pub(in crate::server) fn progress<C: Copy, M>(
    call: exchange::Id<C, crate::Key>,
    boundary: Boundary,
    mode: &mut M,
) where
    M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
{
    if let Some(observer) = mode.observer() {
        Transitions::transition(observer, call.stream(), Transition::BodyProgress);
    }
    if matches!(boundary, Boundary::End) {
        mode.observe(life::Event::InputFinished(call));
    }
}

fn discard_finished<
    'd,
    I: Reset<'d, O>,
    O: credit::Origin,
    C: Copy,
    M,
    const N: usize,
    const DATA: usize,
>(
    input: server::Selected<'_, I, N>,
    data: [event::DataPayload<'d>; DATA],
    boundary: Boundary,
    ledger: &mut credit::Ledger<'_, O>,
    call: exchange::Id<C, crate::Key>,
    mode: &mut M,
) -> Option<numbers::ErrorCode>
where
    [(); DATA]: event::AtMostOne,
    M: life::Mode<C, crate::Key, Observer: Transitions<crate::Key>>,
{
    if DATA == 0 {
        return None;
    }
    progress(call, boundary, mode);
    for data in data {
        data.discard();
    }
    Some(release_request(
        Reset::release(input.remove()),
        ledger,
        call,
        mode,
        numbers::ErrorCode::ProtocolError,
    ))
}

pub(in crate::server) fn release_request<O, Owner: Copy, M>(
    value: credit::Release<O>,
    ledger: &mut credit::Ledger<'_, O>,
    call: exchange::Id<Owner, crate::Key>,
    mode: &mut M,
    code: numbers::ErrorCode,
) -> numbers::ErrorCode
where
    O: credit::Origin,
    M: life::Mode<Owner, crate::Key, Observer: Transitions<crate::Key>>,
{
    match value.try_abandon(ledger, &mut mode.body(call)) {
        Ok(()) => code,
        Err(error) => numbers::ErrorCode::CODES.credit(&error),
    }
}

pub(in crate::server) fn failure<'d, X: Plan<'d>>(
    turn: &mut Turn<'_, '_, 'd, X>,
    call: exchange::Id<X::Conn, crate::Key>,
    error: &crate::conn::Error,
) -> numbers::ErrorCode {
    let code = error.code();
    respond(turn.mode, call, error, turn.report);
    code
}

pub(in crate::server) fn release<T, const N: usize>(
    task: registry::Entry<'_, T>,
    quota: [&mut u32; N],
) {
    task.discard();
    Quota::new(quota).refund();
}

pub enum Outcome {
    Idle,
    Ingress,
}

pub trait Diagnostics<C: Copy, M, E: event::Evidence, const TASK: bool>:
    Report<C, crate::Key, crate::conn::Error>
{
    type Retained;
    fn failure(
        &mut self,
        mode: &mut M,
        call: exchange::Id<C, crate::Key>,
        error: crate::conn::Error,
    ) -> Self::Retained
    where
        Self: Sized,
        M: life::Mode<C, crate::Key>,
    {
        if TASK {
            respond(mode, call, &error, self);
        }
        self.after(call, error)
    }
    fn after(
        &mut self,
        call: exchange::Id<C, crate::Key>,
        error: crate::conn::Error,
    ) -> Self::Retained;
    fn retired(&mut self, mode: &mut M, owner: C, value: Option<E::Retired>);
}

impl<C, M, P> Diagnostics<C, M, event::Retirement, true> for P
where
    C: Copy,
    M: life::Mode<C, crate::Key>,
    P: Report<C, crate::Key, crate::conn::Error>,
{
    type Retained = crate::conn::Error;
    fn after(
        &mut self,
        _: exchange::Id<C, crate::Key>,
        error: crate::conn::Error,
    ) -> crate::conn::Error {
        error
    }
    fn retired(&mut self, mode: &mut M, owner: C, value: Option<event::Retirement>) {
        if let Some(value) = value {
            value.release(mode, owner, cause::Staging::Reset);
        }
    }
}

impl<C: Copy, E: event::Evidence, P> Diagnostics<C, mode::Disabled, E, false> for P
where
    P: Report<C, crate::Key, crate::conn::Error>,
{
    type Retained = ();
    fn after(&mut self, call: exchange::Id<C, crate::Key>, error: crate::conn::Error) {
        self.protocol(Scope::Exchange(call), &error);
    }
    fn retired(&mut self, _: &mut mode::Disabled, _: C, value: Option<E::Retired>) {
        drop(value);
    }
}
