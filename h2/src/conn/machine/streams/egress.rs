use crate::block::{Initial, Plan, Response};
use crate::{
    conn::{
        self, event, machine,
        machine::streams::{Limit, Writer},
        outputs::{self, headers},
        registry,
    },
    frame::numbers,
    stream,
};
use core::ops::ControlFlow;
use sark_core::{life, manifold::stream::Boundary};
use sark_http::field;

#[repr(transparent)]
pub struct Egress<'a, 'd, R: Initial> {
    pub(in crate::conn) conn: &'a mut machine::Protocol<'d, R>,
}

const _: () = {
    assert!(size_of::<Egress<'_, '_, Response>>() == size_of::<usize>());
    assert!(align_of::<Egress<'_, '_, Response>>() == align_of::<usize>());
};

impl<'d, R: Initial> Egress<'_, 'd, R> {
    pub(crate) fn borrow(&mut self) -> Egress<'_, 'd, R> {
        Egress { conn: self.conn }
    }

    pub(crate) fn protocol(&self) -> &machine::Protocol<'d, R> {
        self.conn
    }

    pub fn clear<C: Copy, M: life::Mode<C, stream::Key>>(&mut self, owner: C, mode: &mut M) {
        if !self.conn.egress.headers.is_idle() {
            self.conn.egress.headers.abandon();
        }
        self.conn
            .egress
            .outbound
            .payloads
            .clear(&mut self.conn.state, owner, mode);
    }

    /// Schedules a reset, returning an inactive key to its caller.
    pub fn try_cancel(
        &mut self,
        key: stream::Key,
        error: numbers::ErrorCode,
    ) -> Result<(), stream::Key> {
        reset::<event::Ignore, R>(self.borrow(), key, error).map(drop)
    }

    pub fn cancel(&mut self, key: stream::Key, error: numbers::ErrorCode) {
        let _ = self.try_cancel(key, error);
    }

    pub fn try_send(
        &mut self,
        id: stream::Id,
        data: &[u8],
        boundary: Boundary,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        self.try_parts(id, data, &[], boundary)
    }

    pub fn try_parts(
        &mut self,
        id: stream::Id,
        first: &[u8],
        second: &[u8],
        boundary: Boundary,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        let writer = by_id(self.borrow(), id).ok_or(conn::Error::UnknownStream(id))?;
        write(writer, first, second, boundary, Limit::MAX)
    }

    pub fn try_to(
        &mut self,
        key: stream::Key,
        first: &[u8],
        second: &[u8],
        boundary: Boundary,
        max: Limit,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        write(
            Writer::new(self.borrow(), key)?,
            first,
            second,
            boundary,
            max,
        )
    }

    pub fn trail<S: field::Source>(
        &mut self,
        id: stream::Id,
        source: S,
    ) -> Result<(), conn::Error> {
        send_headers(by_header(self.borrow(), id)?, source, Boundary::End)
    }

    pub fn discard(&mut self, key: stream::Key) -> ControlFlow<()> {
        self.conn.egress.headers.discard(key)
    }

    pub fn try_commit(
        &mut self,
        key: stream::Key,
    ) -> Result<ControlFlow<outputs::Full>, conn::Error> {
        let (writer, result) = Writer::waiting(self.conn, key)?.commit();
        let flow = result?;
        if flow.is_continue() {
            writer.finish()?;
        }
        Ok(flow)
    }
}

impl Egress<'_, '_, Response> {
    pub fn request<S: field::Source>(
        &mut self,
        source: S,
        boundary: Boundary,
    ) -> Result<stream::Id, conn::Error> {
        self.request_key(source, boundary).map(stream::Key::id)
    }

    pub fn request_key<S: field::Source>(
        &mut self,
        source: S,
        boundary: Boundary,
    ) -> Result<stream::Key, conn::Error> {
        if self.conn.state.lifecycle.goaway_received.is_some()
            || self.conn.state.lifecycle.is_goaway()
        {
            return Err(conn::Error::StreamGoneAway);
        }
        let limit = match self.conn.state.peer.max_concurrent_streams {
            Some(limit) => limit as usize,
            None => usize::MAX,
        };
        let next = self
            .conn
            .state
            .stream_history
            .next_local()
            .ok_or(conn::Error::StreamIdExhausted)?;
        let proof = next.id();
        let send = self.conn.state.peer.initial_window_size;
        let recv = self.conn.state.local.initial_window_size;
        let active = self.conn.state.active_streams.store.local_len();
        if active >= limit {
            return Err(conn::Error::StreamLimit { active, limit });
        }
        let vacant = self
            .conn
            .state
            .active_streams
            .store
            .vacant(proof)
            .map_err(conn::Error::Admission)?;
        let key = vacant.key();
        let outputs::Egress {
            outbound,
            headers: encoder,
        } = &mut self.conn.egress;
        let method = headers::raw::encode(
            encoder,
            outbound,
            key,
            source,
            boundary,
            &self.conn.state.peer,
        )?;
        vacant.insert(
            stream::Lifecycle::open_local(boundary, method),
            send,
            recv,
            0,
            false,
        );
        next.commit();
        Ok(key)
    }
}
impl Egress<'_, '_, Plan> {
    pub fn respond<S: field::Source>(
        &mut self,
        id: stream::Id,
        source: S,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        send_headers(by_header(self.borrow(), id)?, source, boundary)
    }

    pub fn respond_key<S: field::Source>(
        &mut self,
        stream: stream::Key,
        source: S,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        let writer = Writer::try_from((self.borrow(), stream))?;
        send_headers(writer, source, boundary)
    }

    pub fn retire(
        &mut self,
        key: stream::Key,
        error: numbers::ErrorCode,
    ) -> Option<event::Retirement> {
        reset::<event::Retirement, Plan>(self.borrow(), key, error)
            .ok()
            .flatten()
    }
}

fn reset<V: event::Evidence, R: Initial>(
    out: Egress<'_, '_, R>,
    key: stream::Key,
    error: numbers::ErrorCode,
) -> Result<Option<V::Retired>, stream::Key> {
    match out.conn.state.active_streams.begin_reset(key, error) {
        registry::raw::Begin::Started => {
            Ok(out.conn.state.retire_reset::<V>(&mut out.conn.egress, key))
        }
        registry::raw::Begin::Inactive => Err(key),
    }
}

fn by_id<'a, 'd, R: Initial>(out: Egress<'a, 'd, R>, id: stream::Id) -> Option<Writer<'a, 'd, R>> {
    let key = out.conn.state.active_streams.store.key(id.nonzero()?)?;
    Writer::checked(out.conn, key)
}

fn by_header<'a, 'd, R: Initial>(
    out: Egress<'a, 'd, R>,
    id: stream::Id,
) -> Result<Writer<'a, 'd, R>, conn::Error> {
    let writer = by_id(out, id).ok_or(conn::Error::UnknownStream(id))?;
    if !writer.conn.egress.headers.is_idle() {
        return Err(conn::Error::HeaderBusy);
    }
    Ok(writer)
}

fn write<'d, R: Initial>(
    mut writer: Writer<'_, 'd, R>,
    first: &[u8],
    second: &[u8],
    boundary: Boundary,
    max: Limit,
) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
    let sent = writer.send_parts(first, second, boundary, max)?;
    if sent.is_continue() {
        writer.finish()?;
    }
    Ok(sent)
}

fn send_headers<'d, R: Initial, S: field::Source>(
    writer: Writer<'_, 'd, R>,
    source: S,
    boundary: Boundary,
) -> Result<(), conn::Error> {
    let prepared = writer
        .prepare::<false, _>(source, boundary)
        .map_err(|failure| failure.1)?;
    let (writer, result) = prepared.commit();
    match result? {
        ControlFlow::Continue(()) => writer.finish(),
        ControlFlow::Break(full) => {
            writer.conn.egress.headers.abandon();
            Err(full.into())
        }
    }
}
