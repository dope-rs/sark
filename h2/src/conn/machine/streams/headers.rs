use core::ops::ControlFlow;

use o3::buffer::{resident, storage};
use sark_core::{life::session, manifold::stream::Boundary};
use sark_http::{field, field::metadata::section::rules};

use crate::{
    conn::{
        self, event, machine,
        machine::streams::Writer,
        outputs::{self, headers},
    },
    stream,
};

#[repr(transparent)]
pub struct Headers<
    'a,
    'd,
    R: crate::Role,
    F: rules::Policy = rules::RetainRaw,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>> = storage::Shared,
    A: rules::Push = rules::RejectPush,
    E: event::Evidence = event::Retirement,
> {
    pub(super) conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
}

const _: () = {
    use core::mem::{align_of, size_of};

    assert!(size_of::<Headers<'static, 'static, crate::ClientRole>>() == size_of::<usize>());
    assert!(align_of::<Headers<'static, 'static, crate::ClientRole>>() == align_of::<usize>());
};

impl<'d, R, F, C, A, E> Headers<'_, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn trail<S: field::Source>(
        &mut self,
        id: stream::Id,
        source: S,
    ) -> Result<(), conn::Error> {
        Self::send(self.by_id(id)?, source, Boundary::End)
    }

    pub fn trail_key<S: field::Source>(
        &mut self,
        key: stream::Key,
        source: S,
    ) -> Result<(), conn::Error> {
        let writer = Writer::try_from((&mut *self.conn, key))?;
        Self::send(writer, source, Boundary::End)
    }

    fn by_id(&mut self, id: stream::Id) -> Result<Writer<'_, 'd, R, F, C, A, E>, conn::Error> {
        let writer = self
            .conn
            .streams()
            .by_id(id)
            .ok_or(conn::Error::UnknownStream(id))?;
        if !writer.conn.egress.headers.is_idle() {
            return Err(conn::Error::HeaderBusy);
        }
        Ok(writer)
    }

    fn send<S: field::Source>(
        writer: Writer<'_, 'd, R, F, C, A, E>,
        source: S,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        let prepared = writer
            .prepare::<false, _>(source, boundary)
            .map_err(|failure| failure.1)?;
        let (mut writer, result) = prepared.commit();
        match result? {
            ControlFlow::Continue(()) => writer.finish(),
            ControlFlow::Break(full) => {
                let _ = writer.clear();
                Err(full.into())
            }
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.conn.egress.headers.is_idle()
    }

    pub(crate) fn prepare<S: field::Source>(
        &mut self,
        key: stream::Key,
        source: S,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        let writer = Writer::try_from((&mut *self.conn, key))?;
        writer
            .prepare::<false, _>(source, boundary)
            .map(drop)
            .map_err(|failure| failure.1)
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

    pub fn discard(&mut self, key: stream::Key) -> ControlFlow<()> {
        self.conn.egress.headers.discard(key)
    }
}

impl<'d, F, C, A, E> Headers<'_, 'd, crate::ClientRole, F, C, A, E>
where
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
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

impl<'d, 'a, F, C, A, E> Headers<'a, 'd, crate::ServerRole, F, C, A, E>
where
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn respond<S: field::Source>(
        &mut self,
        id: stream::Id,
        source: S,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        Self::send(self.by_id(id)?, source, boundary)
    }

    pub fn respond_key<S: field::Source>(
        &mut self,
        stream: stream::Key,
        source: S,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        let writer = Writer::try_from((&mut *self.conn, stream))?;
        Self::send(writer, source, boundary)
    }
}
