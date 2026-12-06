use crate::block::Initial;
use core::ops::ControlFlow;
use o3::buffer::{self, resident, storage::Shared};
use sark_core::{
    life::{self, owners, session},
    manifold::stream::Boundary,
};
use sark_http::{field, field::metadata::section::rules, payload::response::Method};

use crate::{
    conn::{
        self, event, machine,
        machine::streams,
        outputs::{self, headers},
    },
    frame::{layout, numbers},
    server::response,
    stream,
};

pub(crate) mod raw;

type Admission<W, H> = Result<H, (W, conn::Error)>;
type Publication<W> = (W, Result<ControlFlow<outputs::Full>, conn::Error>);

pub struct Writer<'a, 'd, R, F, C, A, E, const PREPARED: bool = false>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub(super) conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
    pub(super) key: stream::Key,
}

impl<'a, 'd, R, F, C, A, E> Writer<'a, 'd, R, F, C, A, E>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn new(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
    ) -> Result<Self, conn::Error> {
        Self::checked(conn, key).ok_or(conn::Error::InactiveStream(key))
    }

    pub(super) fn checked(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
    ) -> Option<Self> {
        conn.state.active_streams.store.record_at(key)?;
        Some(Self { conn, key })
    }

    pub(crate) fn method(&mut self) -> Result<Method, conn::Error> {
        let target = raw::Target::from(&mut *self);
        target
            .record
            .method
            .ok_or(conn::Error::InactiveStream(target.key))
    }

    pub(crate) fn prepare<const TAIL: bool, S: field::Source>(
        mut self,
        source: S,
        boundary: Boundary,
    ) -> Admission<Self, Writer<'a, 'd, R, F, C, A, E, true>> {
        let state = raw::Target::from(&mut self).record.state;
        let send = match stream::Sending::new(state, boundary) {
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
            Ok(()) => Ok(Writer {
                conn: self.conn,
                key: self.key,
            }),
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
        raw::parts(
            self.into(),
            layout::Parts::new(first, second),
            boundary,
            max,
        )
    }

    pub fn try_parts(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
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
        let mut writer = Self::new(conn, key)?;
        let result = raw::prefixed((&mut writer).into(), prefix, body, boundary)?;
        if result.is_continue() {
            writer.finish()?;
        }
        Ok(result)
    }

    pub fn send_pending<const STAGED: bool, K: Copy, M: life::Mode<K, stream::Key>>(
        &mut self,
        pending: &mut response::raw::Pending<'d>,
        boundary: Boundary,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        raw::pending::<STAGED, _, _, _, _, _, _, _>(self, pending, boundary, owner)
    }

    pub fn clear(&mut self) -> ControlFlow<()> {
        self.conn.egress.headers.discard(self.key)
    }

    pub fn finish(self) -> Result<(), conn::Error> {
        streams::raw::finish(self)
    }

    pub fn reset<V: event::Evidence>(self, error: numbers::ErrorCode) -> Option<V::Retired> {
        streams::raw::reset::<V, _, _, _, _, _>(self, error)
    }

    pub fn headers<S: field::Source>(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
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
                result.map(|flow| flow.map_break(conn::DataBlock::from)),
            ));
        }
        let writer = Self::new(conn, key)?;
        let (writer, result) = match writer.prepare::<true, _>(source, boundary) {
            Ok(prepared) => prepared.commit(),
            Err((writer, error)) => (writer, Err(error)),
        };
        let result = match result {
            Err(error) if error.is_pressure() => Ok(ControlFlow::Break(conn::DataBlock::Egress)),
            result => result.map(|flow| flow.map_break(conn::DataBlock::from)),
        };
        Ok((writer, result))
    }

    pub(crate) fn resume(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
    ) -> Result<(Self, Result<ControlFlow<conn::DataBlock>, conn::Error>), conn::Error> {
        let (writer, result) = Writer::waiting(conn, key)?.commit();
        Ok((
            writer,
            result.map(|flow| flow.map_break(conn::DataBlock::from)),
        ))
    }
}

impl<'a, 'd, R, F, C, A, E> Writer<'a, 'd, R, F, C, A, E, true>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    fn held(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
    ) -> Result<Self, conn::Error> {
        if conn.state.active_streams.store.record_at(key).is_none() {
            conn.egress.headers.abandon();
            return Err(conn::Error::InactiveStream(key));
        }
        Ok(Self { conn, key })
    }

    pub(super) fn waiting(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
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

    pub(crate) fn commit(mut self) -> Publication<Writer<'a, 'd, R, F, C, A, E>> {
        let result = streams::raw::publish(&mut self);
        let mut writer = Writer {
            conn: self.conn,
            key: self.key,
        };
        let result = result.map(|flow| {
            flow.map_continue(|send| {
                let state = &mut raw::Target::from(&mut writer).record.state;
                *state = send.apply(*state);
            })
        });
        (writer, result)
    }

    pub(crate) fn discard(self) -> Writer<'a, 'd, R, F, C, A, E> {
        self.conn.egress.headers.abandon();
        Writer {
            conn: self.conn,
            key: self.key,
        }
    }
}

impl<'a, 'd, R, F, C, A, E> TryFrom<(&'a mut machine::Connection<'d, R, F, C, A, E>, stream::Key)>
    for Writer<'a, 'd, R, F, C, A, E>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    type Error = conn::Error;

    fn try_from(
        (conn, key): (&'a mut machine::Connection<'d, R, F, C, A, E>, stream::Key),
    ) -> Result<Self, Self::Error> {
        if !conn.egress.headers.is_idle() {
            return Err(conn::Error::HeaderBusy);
        }
        Self::new(conn, key)
    }
}
