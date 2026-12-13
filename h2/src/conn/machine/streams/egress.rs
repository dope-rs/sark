use crate::block::{Initial, Plan, Response};
use crate::{
    conn::{
        self, event, machine,
        machine::streams::{Idle, Limit, Writer, writer},
        outputs,
        registry::states,
    },
    frame::numbers,
    stream,
};
use core::ops::ControlFlow;
use sark_core::http::field;
use sark_core::{life, manifold::stream::Boundary};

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

    pub fn clear<C: Copy, M: life::Mode<C, crate::Key>>(&mut self, owner: C, mode: &mut M) {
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
        key: crate::Key,
        error: numbers::ErrorCode,
    ) -> Result<(), crate::Key> {
        match reset::<event::Ignore, R>(self.borrow(), key, error, &mut None) {
            states::Begin::Started => Ok(()),
            states::Begin::Inactive => Err(key),
        }
    }

    pub fn cancel(&mut self, key: crate::Key, error: numbers::ErrorCode) {
        reset::<event::Ignore, R>(self.borrow(), key, error, &mut None);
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
        key: crate::Key,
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

    pub fn discard(&mut self, key: crate::Key) -> ControlFlow<()> {
        self.conn.egress.headers.discard(key)
    }

    pub fn try_commit(
        &mut self,
        key: crate::Key,
    ) -> Result<ControlFlow<outputs::Full>, conn::Error> {
        Writer::waiting(self.borrow(), key)?.complete::<false>()
    }
}

impl Egress<'_, '_, Response> {
    pub fn request<S: field::Source>(
        &mut self,
        source: S,
        boundary: Boundary,
    ) -> Result<stream::Id, conn::Error> {
        self.request_key(source, boundary).map(crate::Key::id)
    }

    pub fn request_key<S: field::Source>(
        &mut self,
        source: S,
        boundary: Boundary,
    ) -> Result<crate::Key, conn::Error> {
        if self.conn.state.lifecycle.goaway().is_some() || self.conn.state.lifecycle.is_goaway() {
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
        let active = self.conn.state.active_streams.store.local_len();
        if active >= limit {
            return Err(conn::Error::StreamLimit { active, limit });
        }
        self.conn.state.active_streams.store.open_local(
            next,
            &mut self.conn.egress,
            &self.conn.state.peer,
            self.conn.state.local.initial_window_size,
            source,
            boundary,
        )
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
        stream: crate::Key,
        source: S,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        let writer = Idle::acquire(self.borrow())
            .ok_or(conn::Error::HeaderBusy)?
            .writer(stream)?;
        send_headers(writer, source, boundary)
    }

    pub fn retire(
        &mut self,
        key: crate::Key,
        error: numbers::ErrorCode,
    ) -> Option<event::Retirement> {
        let mut retired = None;
        reset::<event::Retirement, Plan>(self.borrow(), key, error, &mut retired);
        retired
    }
}

fn reset<V: event::Evidence, R: Initial>(
    out: Egress<'_, '_, R>,
    key: crate::Key,
    error: numbers::ErrorCode,
    retired: &mut Option<V::Retired>,
) -> states::Begin {
    let begin = out.conn.state.active_streams.begin_reset(key, error);
    if begin == states::Begin::Started {
        out.conn
            .state
            .retire_reset::<V>(&mut out.conn.egress, key, retired);
    }
    begin
}

fn by_id<'a, 'd, R: Initial>(out: Egress<'a, 'd, R>, id: stream::Id) -> Option<Writer<'a, 'd, R>> {
    let id = id.nonzero()?;
    writer::select(out.conn, |store| states::Transition::named(store, id))
}

fn by_header<'a, 'd, R: Initial>(
    out: Egress<'a, 'd, R>,
    id: stream::Id,
) -> Result<Idle<Writer<'a, 'd, R>>, conn::Error> {
    let writer = by_id(out, id).ok_or(conn::Error::UnknownStream(id))?;
    writer
        .egress
        .headers
        .is_idle()
        .then_some(Idle(writer))
        .ok_or(conn::Error::HeaderBusy)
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
        writer.finish();
    }
    Ok(sent)
}

fn send_headers<R: Initial, S: field::Source>(
    writer: Idle<Writer<'_, '_, R>>,
    source: S,
    boundary: Boundary,
) -> Result<(), conn::Error> {
    let prepared = writer
        .prepare::<false, _>(source, boundary)
        .map_err(|failure| failure.1)?;
    prepared.complete::<true>().map(drop)
}
