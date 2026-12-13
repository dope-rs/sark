use crate::{
    Egress,
    session::{BodySlot, Slot, output},
    wire::{self, head::Connection, parsing},
};
use core::ops::ControlFlow;
use dope::manifold::network::{
    conn::egress,
    listener::conn::{self, write},
};
use o3::buffer::{hold, resident::bound};
use sark_core::http::payload::{fixed, response::dispatch::Sync};
use sark_core::life::{
    self, exchange,
    response::{Capture, Record},
    sequence,
};
use std::mem::take;

pub(super) const MINIMUM: usize = 1024;

pub(super) fn reject<'d, C: Copy, L: sequence::Mode<C>, const HEAD: bool>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
    reason: parsing::Rejection<'d>,
) -> parsing::Reason<'d> {
    let result = match reason {
        parsing::Rejection::Close(reason) => Ok(reason),
        parsing::Rejection::Decode(cause) => {
            life.observe(life::Event::InputFailed { exchange, cause });
            Ok(wire::Failure::Route(cause).reason())
        }
        parsing::Rejection::Failed(cause) => Err(cause),
    };
    if HEAD {
        life.reject(exchange);
    } else {
        exchange.retire(life, life::Outcome::Rejected);
    }
    match result {
        Ok(reason) => reason,
        Err(cause) => {
            life.diagnostic(&cause);
            cause.reason()
        }
    }
}

pub(super) fn copied<C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
    fact: Record,
) -> usize {
    match fact {
        Record::Copied(copy) => {
            life.observe(life::Event::ResponseBodyCopied {
                exchange,
                read: copy.read,
                written: copy.written,
                cause: copy.cause,
            });
            copy.written
        }
        Record::Linked | Record::None => 0,
    }
}

pub(super) fn recorded_bytes<C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
    capture: &mut L::Response,
    fixed: Option<usize>,
) -> Option<usize> {
    let record = <L::Response as Capture<Sync>>::record(capture)?;
    let bytes = copied(life, exchange, take(record));
    Some(fixed.unwrap_or(bytes))
}

pub(super) fn commit_bytes<C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<C, u64>,
    capture: &mut L::Response,
    fixed: Option<usize>,
) {
    if let Some(bytes) = recorded_bytes(life, exchange, capture, fixed) {
        let empty = hold::Charge::default();
        life.commit_link(session, exchange, bytes, empty, empty);
    }
}

pub(super) fn publish<'turn, 'd, X, G, L, const COUNT: usize>(
    native: BodySlot<'_, 'turn, '_, '_, 'd, X, G, COUNT>,
    life: &mut L,
    session: &mut L::Session,
    id: conn::Id<'d, X::Id>,
    connect: Connection,
) -> Result<(), egress::Failure>
where
    X: conn::Spec<'d, Tag: Default + 'd>,
    G: bound::Bound,
    L: sequence::Mode<conn::Id<'d, X::Id>, TransportTag = X::Tag>,
{
    let sent = life.staged_tag(session, id);
    let result = write::Staged::try_publish(native, sent.unwrap_or_default(), connect.into());
    if let Some(tag) = sent
        && let Some((exchange, charge)) = life.transport(id, tag)
    {
        match result {
            Ok(()) => life.accept(session, exchange, charge),
            Err(_) => life.unstage(session, exchange, charge),
        }
    }
    result
}

pub(super) fn retire<K: Copy, L: sequence::Mode<K>, S>(
    life: &mut L,
    exchange: exchange::Id<K, u64>,
    capture: &mut L::Response,
    source: S,
) {
    exchange.retire(life, life::Outcome::Completed);
    drop(source);
    *capture = Default::default();
}

pub struct Writer<'a, 'd, A, S, C> {
    pub output: &'a mut output::Response<'d, A, S>,
    pub capture: C,
    pub connection: Connection,
    pub checkpoint: usize,
    pub remaining: u32,
}

impl<'d, A, S, C> Writer<'_, 'd, A, S, C> {
    pub fn batch_step<X: conn::Spec<'d>, G: bound::Bound>(
        &mut self,
        output: &Egress<'_, '_, '_, 'd, X, G>,
    ) -> ControlFlow<()> {
        let written = output.written().into_usize();
        if self.remaining == 0
            || self.connection == Connection::Close
            || written > write::HEADER_CAPACITY - MINIMUM
        {
            return ControlFlow::Break(());
        }
        self.checkpoint = written;
        ControlFlow::Continue(())
    }

    pub(super) fn rewind<X: conn::Spec<'d>, G: bound::Bound>(
        &mut self,
        native: &mut Egress<'_, '_, '_, 'd, X, G>,
    ) where
        C: Default,
    {
        native.truncate(self.checkpoint);
        self.capture = C::default();
    }

    pub(super) fn finish_fixed<'turn, X, G, L>(
        &mut self,
        native: Slot<'_, 'turn, '_, '_, 'd, X, G>,
        body: fixed::Body<'d>,
        life: &mut L,
        id: conn::Id<'d, X::Id>,
        end: Connection,
    ) -> Result<(), egress::Failure>
    where
        X: conn::Spec<'d, Tag: Default + 'd>,
        G: bound::Bound,
        &'d [u8]: Into<X::Body>,
        L: sequence::Mode<conn::Id<'d, X::Id>, Session = S, Response = C, TransportTag = X::Tag>,
    {
        if body.is_empty() {
            drop(write::Turn::finish(native, end.into()));
            Ok(())
        } else {
            let native = write::Turn::stage(native, body.as_slice());
            publish(native, life, &mut self.output.session, id, end)
        }
    }
}
