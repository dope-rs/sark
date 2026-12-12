use crate::block::Initial;
use core::{ops::ControlFlow, ptr::NonNull};
use o3::buffer::{self, storage::Shared};
use sark_core::{
    life::{self, owners},
    manifold::stream::Boundary,
};
use sark_http::{field, payload::response::Method};

use crate::{
    conn::{
        self, event, machine,
        machine::streams,
        outputs::{Full, headers},
        registry::record::Active,
    },
    frame::{layout, numbers},
    server::response,
    stream,
};

pub(crate) mod raw;

type Admission<W, H> = Result<H, (W, conn::Error)>;

pub struct Writer<'a, 'd, R, const PREPARED: bool = false>
where
    R: Initial,
{
    pub(super) conn: &'a mut machine::Protocol<'d, R>,
    pub(super) key: stream::Key,
    record: NonNull<Active>,
}

impl<'a, 'd, R: Initial, const PREPARED: bool> Writer<'a, 'd, R, PREPARED> {
    pub(super) fn phase<const NEXT: bool>(self) -> Writer<'a, 'd, R, NEXT> {
        Writer {
            conn: self.conn,
            key: self.key,
            record: self.record,
        }
    }
}

fn select<'a, 'd, R: Initial, const PREPARED: bool>(
    conn: &'a mut machine::Protocol<'d, R>,
    key: stream::Key,
) -> Result<Writer<'a, 'd, R, PREPARED>, conn::Error> {
    let Some(record) = conn.state.active_streams.store.active_mut(key) else {
        if PREPARED {
            conn.egress.headers.abandon();
        }
        return Err(conn::Error::InactiveStream(key));
    };
    let record = NonNull::from(record);
    Ok(Writer { conn, key, record })
}

impl<'a, 'd, R> Writer<'a, 'd, R>
where
    R: Initial,
{
    pub fn new(output: streams::Egress<'a, 'd, R>, key: stream::Key) -> Result<Self, conn::Error> {
        select(output.conn, key)
    }

    pub(crate) fn method(&self) -> Option<Method> {
        raw::record(self).method
    }

    pub(crate) fn prepare<const TAIL: bool, S: field::Source>(
        self,
        source: S,
        boundary: Boundary,
    ) -> Admission<Self, Writer<'a, 'd, R, true>> {
        let send = match stream::Sending::new(raw::record(&self).state, boundary) {
            Ok(send) => send,
            Err(error) => {
                let error = conn::Error::Transition(self.key.id(), error);
                return Err((self, error));
            }
        };
        let egress = &mut self.conn.egress;
        match headers::raw::prepare(
            &mut egress.headers,
            TAIL.then_some(&mut egress.outbound),
            source,
            &self.conn.state.peer,
            self.key,
            send,
        ) {
            Ok(()) => Ok(self.phase()),
            Err(error) => Err((self, error)),
        }
    }

    pub fn send_parts(
        &mut self,
        first: &[u8],
        second: &[u8],
        boundary: Boundary,
        max: streams::Limit,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        let sent = raw::Target::from(self).publish::<false>(
            layout::Parts::new(first, second),
            boundary,
            max,
        )?;
        Ok(sent
            .blocked
            .map_or(ControlFlow::Continue(sent.bytes), ControlFlow::Break))
    }

    pub fn try_parts(
        output: streams::Egress<'a, 'd, R>,
        key: stream::Key,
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
        let result = raw::prefixed((&mut writer).into(), prefix, body, boundary)?;
        if result.is_continue() {
            writer.finish();
        }
        Ok(result)
    }

    pub fn send_pending<const STAGED: bool, K: Copy, M: life::Mode<K, stream::Key>>(
        &mut self,
        pending: &mut response::raw::Pending<'d>,
        boundary: Boundary,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<conn::Sent, conn::Error> {
        raw::pending::<STAGED, _, _, _>(self, pending, boundary, owner)
    }

    pub fn clear(&mut self) -> ControlFlow<()> {
        self.conn.egress.headers.discard(self.key)
    }

    pub fn finish(self) {
        streams::raw::finish(self);
    }

    pub fn reset<V: event::Evidence>(self, error: numbers::ErrorCode) -> Option<V::Retired> {
        streams::raw::reset::<V, _>(self, error)
    }

    pub fn headers<S: field::Source>(
        streams::Egress { conn }: streams::Egress<'a, 'd, R>,
        key: stream::Key,
        source: S,
        boundary: Boundary,
        released: &mut bool,
    ) -> Result<(Self, Result<ControlFlow<conn::DataBlock>, conn::Error>), conn::Error> {
        if let Some(waiting) = conn.egress.headers.pending() {
            if waiting != key {
                return Err(conn::Error::HeaderBusy);
            }
            drop(source);
            let result = Writer::held(conn, key).map(Writer::commit);
            if !matches!(&result, Ok((_, Ok(ControlFlow::Break(_))))) {
                *released = true;
            }
            let (writer, result) = result?;
            return Ok((
                writer,
                result.map(|flow| flow.map_break(conn::DataBlock::from).map_continue(drop)),
            ));
        }
        let writer = Self::new(streams::Egress { conn }, key)?;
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
    fn held(conn: &'a mut machine::Protocol<'d, R>, key: stream::Key) -> Result<Self, conn::Error> {
        select(conn, key)
    }

    pub(crate) fn waiting(
        streams::Egress { conn }: streams::Egress<'a, 'd, R>,
        key: stream::Key,
    ) -> Result<Self, conn::Error> {
        if conn.egress.headers.pending() == Some(key) {
            return Self::held(conn, key);
        }
        conn.state
            .active_streams
            .store
            .record_at(key)
            .ok_or(conn::Error::InactiveStream(key))?;
        Err(conn::Error::HeaderBusy)
    }

    pub(crate) fn commit(mut self) -> streams::Publication<Writer<'a, 'd, R>> {
        let step = streams::raw::publish::<false, _>(&mut self).map(|step| {
            step.map_continue(|(send, body)| {
                let state = &mut raw::parts(&mut self).3.state;
                *state = send.apply(*state);
                body
            })
        });
        (self.phase(), step)
    }

    pub(super) fn complete<const ABANDON: bool>(
        mut self,
    ) -> Result<ControlFlow<Full>, conn::Error> {
        let send = match streams::raw::publish::<ABANDON, _>(&mut self)? {
            ControlFlow::Continue((send, _)) => send,
            ControlFlow::Break(full) => return Ok(ControlFlow::Break(full)),
        };
        let next = send.apply(raw::record(&self).state);
        if next == stream::State::Closed {
            streams::raw::retire(self.phase());
        } else {
            raw::parts(&mut self).3.state = next;
        }
        Ok(ControlFlow::Continue(()))
    }

    pub(crate) fn discard(self) -> Writer<'a, 'd, R> {
        self.conn.egress.headers.abandon();
        self.phase()
    }
}

impl<'a, 'd, R> TryFrom<(streams::Egress<'a, 'd, R>, stream::Key)> for Writer<'a, 'd, R>
where
    R: Initial,
{
    type Error = conn::Error;

    fn try_from(
        (output, key): (streams::Egress<'a, 'd, R>, stream::Key),
    ) -> Result<Self, Self::Error> {
        streams::admit::<R, false>(output, key)
    }
}
