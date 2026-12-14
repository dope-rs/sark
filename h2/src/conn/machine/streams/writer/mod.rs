use crate::block::Initial;
use crate::conn::machine::streams::encode;
use core::{marker::PhantomData, num::NonZero, ops::ControlFlow};
use o3::{
    base::Either,
    buffer::{self, hold::Charge, storage::Shared},
    depot::array::Len,
};
use sark_core::http::{
    field,
    owner::{self, cause, evidence},
    payload::response::{Method, encoded::Prepared},
};
use sark_core::{
    life::{self, owners},
    manifold::stream::Boundary,
};

use crate::{
    conn::{
        self, config, event, machine,
        machine::{ops::state::Flow, streams},
        outputs::{self, Full, headers},
        registry::states,
    },
    flow,
    frame::numbers,
    server::response::{CAPACITY, Pending},
    stream,
};

pub(super) mod target;

pub struct Writer<'a, 'd, R, const PREPARED: bool = false>
where
    R: Initial,
{
    pub(super) egress: &'a mut outputs::Egress<'d>,
    pub(super) peer: &'a config::Settings,
    pub(super) flow: &'a mut Flow,
    pub(super) record: states::Transition<'a>,
    resets: &'a mut states::Pending,
    role: PhantomData<R>,
}

pub(super) fn phase<'a, 'd, R: Initial, const PREPARED: bool, const NEXT: bool>(
    writer: Writer<'a, 'd, R, PREPARED>,
) -> Writer<'a, 'd, R, NEXT> {
    Writer {
        egress: writer.egress,
        peer: writer.peer,
        flow: writer.flow,
        record: writer.record,
        resets: writer.resets,
        role: writer.role,
    }
}

pub(super) fn select<'a, 'd, R: Initial, const PREPARED: bool>(
    conn: &'a mut machine::Protocol<'d, R>,
    key: impl states::Locate,
) -> Option<Writer<'a, 'd, R, PREPARED>> {
    let streams = &mut conn.state.active_streams;
    let Some(record) = key.locate(&mut streams.store) else {
        if PREPARED {
            conn.egress.headers.abandon();
        }
        return None;
    };
    Some(Writer {
        egress: &mut conn.egress,
        peer: &conn.state.peer,
        flow: &mut conn.state.flow,
        record,
        resets: &mut streams.pending,
        role: PhantomData,
    })
}

fn held<'a, 'd, R: Initial, const PREPARED: bool>(
    conn: &'a mut machine::Protocol<'d, R>,
    key: crate::Key,
) -> Result<Writer<'a, 'd, R, PREPARED>, conn::Error> {
    select(conn, key).ok_or(conn::Error::InactiveStream(key))
}

impl<'a, 'd, R> Writer<'a, 'd, R>
where
    R: Initial,
{
    pub fn new(output: streams::Egress<'a, 'd, R>, key: crate::Key) -> Result<Self, conn::Error> {
        held(output.conn, key)
    }

    pub(crate) fn method(&self) -> Option<Method> {
        self.record.get().method
    }

    pub(crate) fn prepare<const TAIL: bool, S: field::Source>(
        mut self,
        source: S,
        boundary: Boundary,
    ) -> streams::Admission<Self, Writer<'a, 'd, R, true>> {
        let result = head::<TAIL>(&mut self, source, boundary);
        prepared(self, result)
    }

    pub(crate) fn inline(
        mut self,
        slot: (&mut Pending<'d>, Len<CAPACITY>),
        fields: &impl field::Source,
        body: impl Prepared,
        length: NonZero<u16>,
    ) -> streams::Admission<Self, Writer<'a, 'd, R, true>> {
        let result = encode::inline(&mut self, fields, body, slot, length);
        prepared(self, result)
    }

    pub fn send_parts(
        &mut self,
        first: &[u8],
        second: &[u8],
        boundary: Boundary,
        max: streams::Limit,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        let (target, output) = target::select(self);
        let sent = target.buffered::<false, _, _>(
            output.paired([first, second]),
            boundary,
            max,
            first.len() + second.len(),
        )?;
        Ok(sent
            .blocked
            .map_or(ControlFlow::Continue(sent.bytes), ControlFlow::Break))
    }

    pub fn try_parts(
        output: streams::Egress<'a, 'd, R>,
        key: crate::Key,
        prefix: &[u8],
        body: &mut Shared,
        offset: usize,
        boundary: Boundary,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        let body = buffer::raw::Input::from(body)
            .try_tail(offset)
            .map_err(|error| {
                let (required, actual) = error.into_parts();
                conn::Error::DataRange {
                    offset: required.get(),
                    prefix: prefix.len(),
                    body: actual,
                }
            })?;
        let mut writer = Self::new(output, key)?;
        let result = target::prefixed(&mut writer, prefix, body, boundary)?;
        if result.is_continue() {
            writer.finish();
        }
        Ok(result)
    }

    pub fn send_pending<const STAGED: bool, K: Copy, M: life::Mode<K, crate::Key>>(
        &mut self,
        pending: &mut Pending<'d>,
        boundary: Boundary,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<conn::Sent, conn::Error> {
        match pending.select() {
            None => Ok(conn::Sent::default()),
            Some(Either::Right(body)) => target::send::<STAGED, _, _>(self, body, boundary, owner),
            Some(Either::Left(mut body)) => {
                let (target, output) = target::select(self);
                let key = target.key;
                let inline = body.get_mut();
                let whole = inline.as_ref().len();
                let outcome = target.buffered::<true, _, _>(
                    output.inline(inline),
                    boundary,
                    streams::Limit::QUANTUM,
                    whole,
                )?;
                let written = outcome.bytes;
                if written != 0 {
                    if M::ENABLED {
                        owner.apply(owner::Effect::new(
                            key,
                            Charge::from_commit(written, 0, 0),
                            owner::Change::StagingReleased(cause::Staging::Buffered),
                        ));
                        owner.copied(
                            key,
                            evidence::Copy {
                                read: written,
                                written,
                                cause: evidence::Cause::Framed,
                            },
                        );
                    }
                    if written == whole {
                        drop(body.withdraw());
                    }
                }
                Ok(outcome)
            }
        }
    }

    pub fn clear(&mut self) -> ControlFlow<()> {
        self.egress.headers.discard(self.record.key())
    }

    pub fn finish(self) {
        if self.record.get().state == stream::State::Closed {
            self.record.remove(false);
        }
    }

    pub fn reset<V: event::Evidence>(self, error: numbers::ErrorCode) -> Option<V::Retired> {
        let (key, resets) = self.record.reset(error, self.resets, false);
        let mut retired = None;
        self.egress.retire::<V>(key.id(), self.flow, &mut retired);
        self.egress.outbound.tail().flush(resets);
        retired
    }

    pub fn headers<S: field::Source>(
        streams::Egress { conn }: streams::Egress<'a, 'd, R>,
        key: crate::Key,
        source: S,
        boundary: Boundary,
        released: &mut bool,
    ) -> Result<(Self, Result<ControlFlow<conn::DataBlock>, conn::Error>), conn::Error> {
        if let Some(waiting) = conn.egress.headers.pending() {
            if waiting != key {
                return Err(conn::Error::HeaderBusy);
            }
            drop(source);
            let result = held(conn, key).map(Writer::commit);
            if !matches!(&result, Ok((_, Ok(ControlFlow::Break(_))))) {
                *released = true;
            }
            let (writer, result) = result?;
            return Ok((
                writer,
                result.map(|flow| flow.map_break(conn::DataBlock::from).map_continue(drop)),
            ));
        }
        let writer = streams::Idle(streams::Egress { conn }).writer(key)?;
        let (writer, result) = match writer.prepare::<true, _>(source, boundary) {
            Ok(prepared) => prepared.commit(),
            Err((writer, error)) => (writer, Err(error)),
        };
        let result = match result {
            Err(error) if error.is_pressure() => Ok(ControlFlow::Break(conn::DataBlock::Egress)),
            result => result.map(|flow| flow.map_break(conn::DataBlock::from).map_continue(drop)),
        };
        Ok((writer, result))
    }
}

impl<'a, 'd, R> Writer<'a, 'd, R, true>
where
    R: Initial,
{
    pub(in crate::conn) fn egress(&mut self) -> &mut outputs::Egress<'d> {
        self.egress
    }

    pub(crate) fn waiting(
        streams::Egress { conn }: streams::Egress<'a, 'd, R>,
        key: crate::Key,
    ) -> Result<Self, conn::Error> {
        if conn.egress.headers.pending() == Some(key) {
            return held(conn, key);
        }
        conn.state
            .active_streams
            .store
            .record_at(key)
            .ok_or(conn::Error::InactiveStream(key))?;
        Err(conn::Error::HeaderBusy)
    }

    pub(crate) fn commit(mut self) -> streams::Publication<Writer<'a, 'd, R>> {
        let progress = publish(&mut self);
        (phase(self), progress)
    }

    pub(super) fn complete<const ABANDON: bool>(
        mut self,
    ) -> Result<ControlFlow<Full>, conn::Error> {
        let send = match headers::commit(&mut self)? {
            ControlFlow::Continue((send, _)) => send,
            ControlFlow::Break(full) if ABANDON => {
                self.egress.headers.abandon();
                return Err(full.into());
            }
            ControlFlow::Break(full) => return Ok(ControlFlow::Break(full)),
        };
        let next = send.apply(self.record.get().state);
        if next == stream::State::Closed {
            self.record.remove(false);
        } else {
            self.record.active().state = next;
        }
        Ok(ControlFlow::Continue(()))
    }

    pub(crate) fn discard(self) -> Writer<'a, 'd, R> {
        self.egress.headers.abandon();
        phase(self)
    }
}

fn prepared<'a, 'd, R: Initial>(
    writer: Writer<'a, 'd, R>,
    result: Result<(), conn::Error>,
) -> streams::Admission<Writer<'a, 'd, R>, Writer<'a, 'd, R, true>> {
    match result {
        Ok(()) => Ok(phase(writer)),
        Err(error) => Err((writer, error)),
    }
}

pub(super) fn head<const TAIL: bool>(
    writer: &mut Writer<'_, '_, impl Initial>,
    source: impl field::Source,
    boundary: Boundary,
) -> Result<(), conn::Error> {
    let (key, record) = writer.record.parts();
    let send = stream::Sending::new(record.state, boundary)
        .map_err(|error| conn::Error::Transition(key.id(), error))?;
    headers::prepare(
        &mut writer.egress.headers,
        TAIL.then_some(&mut writer.egress.outbound),
        source,
        writer.peer,
        key,
        send,
    )
}

fn publish(writer: &mut Writer<'_, '_, impl Initial, true>) -> streams::Published {
    let (send, body) = match headers::commit(writer)? {
        ControlFlow::Continue(grant) => grant,
        ControlFlow::Break(full) => return Ok(ControlFlow::Break(full)),
    };
    let record = writer.record.active();
    record.state = send.apply(record.state);
    let staged = body.map(|grant| {
        grant.map_continue(|credit| {
            record.state = stream::Sending::advance(credit.boundary, record.state);
            let more = credit.boundary == Boundary::More;
            flow::Pair {
                conn: &mut writer.flow.send_window,
                stream: &mut record.send_window,
            }
            .commit(credit, more)
        })
    });
    Ok(ControlFlow::Continue(staged))
}
