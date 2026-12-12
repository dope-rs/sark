use crate::{
    Egress,
    session::{BodySlot, Completion, Flow, Slot, output},
    wire::{head::Connection, parsing},
};
use core::ops::ControlFlow;
use dope::manifold::network::conn::setup::Native;
use dope::{
    core::driver::route::Identity,
    manifold::network::{
        conn::egress::{self, exec},
        listener::conn::{self, write},
        wire,
    },
    net::link::egress::data,
};
use o3::{buffer::hold, mem};
use sark_core::life::{
    self, exchange,
    response::{Capture, Record},
    sequence,
};
use sark_http::payload::{fixed, response::dispatch::Sync};
use std::mem::take;

pub(super) const MINIMUM: usize = 1024;

pub(super) fn reject<'d, C: Copy, L: sequence::Mode<C>, const HEAD: bool>(
    life: &mut L,
    exchange: exchange::Id<C, u64>,
    reason: parsing::Rejection<'d>,
    deferred: &mut Option<fixed::Body<'d>>,
) {
    if HEAD {
        life.reject(exchange);
    } else {
        exchange.retire(life, life::Outcome::Rejected);
    }
    *deferred = Some(match reason {
        parsing::Rejection::Close(reason) => reason,
        parsing::Rejection::Failed(cause) => {
            life.diagnostic(&cause);
            cause.body()
        }
    });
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

pub(super) fn publish<'turn, 'd, ID, W, B, M, const MEASURED: bool, L>(
    native: BodySlot<
        '_,
        'turn,
        '_,
        '_,
        'd,
        conn::Bundle<'d, ID, W, B, L::TransportTag, M, impl Native<'d>>,
        MEASURED,
    >,
    life: &mut L,
    session: &mut L::Session,
    id: conn::Id<'d, ID>,
    connect: Connection,
) -> Result<(), egress::Failure>
where
    ID: Identity,
    W: wire::Spec + 'd,
    B: data::raw::Payload<'d>,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag: 'd>,
{
    let sent = life.staged_tag(session, id);
    let result = write::raw::Staged::try_publish(native, sent.unwrap_or_default(), connect.into());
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
    pub output: &'a mut output::raw::Response<'d, A, S>,
    pub capture: C,
    pub connection: Connection,
    pub checkpoint: usize,
    pub remaining: u32,
}

impl<'d, A, S, C> Writer<'_, 'd, A, S, C> {
    pub fn batch_step<'turn, 'a, 'w, ID, W, B, K, M>(
        &mut self,
        output: &Egress<'turn, 'a, 'w, 'd, ID, W, B, K, M, impl Native<'d>>,
    ) -> ControlFlow<()>
    where
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy,
        M: exec::Mode,
    {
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

    pub(super) fn rewind<'turn, ID, W, B, K, M>(
        &mut self,
        native: &mut Egress<'turn, '_, '_, 'd, ID, W, B, K, M, impl Native<'d>>,
    ) where
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy,
        M: exec::Mode,
        C: Default,
    {
        native.truncate(self.checkpoint);
        self.capture = C::default();
    }

    pub(super) fn finish_fixed<'turn, ID, W, B, M, L>(
        &mut self,
        native: Slot<'_, 'turn, '_, '_, 'd, ID, W, B, L::TransportTag, M, impl Native<'d>>,
        body: fixed::Body<'d>,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion<'turn, 'd>
    where
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag: 'd>,
    {
        if body.is_empty() {
            drop(write::raw::Turn::finish(native, self.connection.into()));
            Ok(Ok(Flow::Continue))
        } else {
            let native = write::raw::Turn::stage(native, body);
            Ok(
                publish(native, life, &mut self.output.session, id, self.connection)
                    .map(|()| Flow::Continue),
            )
        }
    }
}
