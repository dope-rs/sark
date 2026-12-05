use crate::{
    session::{Completion, Empty, Flow, Full, output},
    wire::{head::Connection, parsing},
};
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

pub(super) fn commit_inline<C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<C, u64>,
    capture: &mut L::Response,
) {
    let Some(record) = <L::Response as Capture<Sync>>::record(capture) else {
        return;
    };
    let written = copied(life, exchange, take(record));
    life.commit_link(
        session,
        exchange,
        written,
        hold::Charge::default(),
        hold::Charge::default(),
    );
}

pub(super) fn commit_fixed<C: Copy, L: sequence::Mode<C>>(
    life: &mut L,
    session: &mut L::Session,
    exchange: exchange::Id<C, u64>,
    capture: &mut L::Response,
    body: &fixed::Body<'_>,
) {
    let Some(record) = <L::Response as Capture<Sync>>::record(capture) else {
        return;
    };
    copied(life, exchange, take(record));
    life.commit_link(
        session,
        exchange,
        body.len(),
        hold::Charge::default(),
        hold::Charge::default(),
    );
}

pub(super) fn publish<'a, 'w, 'd: 'a + 'w, ID, W, B, K, M, const MEASURED: bool, L>(
    native: Full<'_, 'a, 'w, 'd, ID, W, B, K, M, MEASURED>,
    life: &mut L,
    session: &mut L::Session,
    id: conn::Id<'d, ID>,
    connect: Connection,
) -> Result<(), egress::Failure>
where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy + Default + 'd,
    M: exec::Mode,
    L: sequence::Mode<conn::Id<'d, ID>, TransportTag = K>,
{
    let sent = life.staged_tag(session, id);
    let result = write::raw::Output::try_publish(native, sent.unwrap_or_default(), connect.into());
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
}

impl<'d, A, S, C> Writer<'_, 'd, A, S, C> {
    pub(super) fn rewind<'n, 'w, ID, W, B, K, M>(
        &mut self,
        native: &mut Empty<'_, 'n, 'w, 'd, ID, W, B, K, M>,
    ) where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        K: Copy,
        M: exec::Mode,
        C: Default,
    {
        native.get_mut().truncate(self.checkpoint);
        self.capture = C::default();
    }

    pub(super) fn finish_fixed<'out, 'n, 'w, ID, W, B, K, M, L>(
        &mut self,
        native: Empty<'out, 'n, 'w, 'd, ID, W, B, K, M>,
        fallback: fixed::Body<'d>,
        life: &mut L,
        id: conn::Id<'d, ID>,
    ) -> Completion
    where
        'd: 'n + 'w,
        ID: Identity,
        W: wire::Spec + 'd,
        B: data::raw::Payload<'d>,
        fixed::Body<'d>: mem::raw::Convert<B>,
        K: Copy + Default + 'd,
        M: exec::Mode,
        L: sequence::Mode<conn::Id<'d, ID>, Session = S, Response = C, TransportTag = K>,
    {
        let reason = if let Some(reason) = self.output.reason
            && native.written().get() == 0
        {
            self.output.reason = None;
            self.output.connection = Connection::Close;
            self.connection = Connection::Close;
            reason
        } else {
            fallback
        };
        if reason.is_empty() {
            write::raw::Output::finish(native, self.connection.into());
            Ok(Ok(Flow::Continue))
        } else {
            let native = write::raw::Output::stage(native, reason);
            Ok(
                publish(native, life, &mut self.output.session, id, self.connection)
                    .map(|()| Flow::Continue),
            )
        }
    }
}
