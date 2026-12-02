use core::{
    ops::ControlFlow,
    ptr::{self, NonNull},
};

use o3::buffer::storage;
use sark_core::{life::session, manifold::stream::Boundary};
use sark_http::{field, field::metadata::section::rules};

use crate::{
    conn::{
        self, event, machine,
        machine::ops::state,
        outputs,
        outputs::headers::{self, Encoded},
    },
    stream,
};

#[repr(transparent)]
pub struct Headers<
    'a,
    'd,
    R: crate::Role,
    F: rules::Policy = rules::RetainRaw,
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>> = storage::Shared,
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
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn trail<S: field::Source>(
        &mut self,
        id: stream::Id,
        source: S,
    ) -> Result<(), conn::Error> {
        let stream = self
            .conn
            .status()
            .stream_key(id)
            .ok_or(conn::Error::UnknownStream(id))?;
        self.trail_key(stream, source)
    }

    pub fn trail_key<S: field::Source>(
        &mut self,
        stream: stream::Key,
        source: S,
    ) -> Result<(), conn::Error> {
        let result = self.try_send(stream, source, Boundary::End)?;
        self.finish(stream, result)
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.conn.egress.headers.is_idle()
    }

    /// # Safety
    /// connection is exclusively borrowed by this Headers call. No selected
    /// field exists until the returned pointer is issued.
    unsafe fn prepared<S: field::Source>(
        connection: *mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
        source: S,
        boundary: Boundary,
    ) -> Result<NonNull<Encoded>, conn::Error> {
        // SAFETY: no selected field loan exists on entry.
        let connection = unsafe { &mut *connection };
        if !connection.egress.headers.is_idle() {
            return Err(conn::Error::HeaderBusy);
        }
        let machine::Connection {
            egress,
            state:
                state::State {
                    settings,
                    active_streams: active,
                    ..
                },
            ..
        } = connection;
        let send = {
            let record = active
                .store
                .active_mut(key)
                .ok_or(conn::Error::InactiveStream(key))?;
            match stream::Sending::new(record.state, boundary) {
                Ok(send) => send,
                Err(error) => return Err(conn::Error::Transition(key.id(), error)),
            }
        };
        egress.headers.prepare(
            source,
            &settings.peer,
            stream::raw::Marked::new(key, matches!(boundary, Boundary::End)),
            send,
        )
    }

    pub(crate) fn prepare<S: field::Source>(
        &mut self,
        key: stream::Key,
        source: S,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        let root = ptr::from_mut(&mut *self.conn);
        // SAFETY: this call owns the exclusive root. The returned loan ends
        // here; its initialized value stays in the original prepared field.
        unsafe { Self::prepared(root, key, source, boundary) }?;
        Ok(())
    }

    pub(super) fn try_send<S: field::Source>(
        &mut self,
        key: stream::Key,
        source: S,
        boundary: Boundary,
    ) -> Result<ControlFlow<outputs::Full>, conn::Error> {
        let root = ptr::from_mut(&mut *self.conn);
        // SAFETY: the original root is exclusively borrowed for this call.
        let selected = unsafe { Self::prepared(root, key, source, boundary) }?;
        // SAFETY: no whole-root reference was recreated after selection.
        unsafe { Self::publish(root, selected) }
    }

    /// # Safety
    /// selected is connection's sole live prepared field loan. The original
    /// root remains exclusively borrowed and is not reborrowed until return.
    unsafe fn publish(
        connection: *mut machine::Connection<'d, R, F, C, A, E>,
        selected: NonNull<Encoded>,
    ) -> Result<ControlFlow<outputs::Full>, conn::Error> {
        let key = unsafe { selected.as_ref() }.stream();
        // SAFETY: state and outbound are disjoint from the selected field.
        let state = unsafe { &mut *ptr::addr_of_mut!((*connection).state) };
        let owner = unsafe { ptr::addr_of_mut!((*connection).egress.headers) };
        let record = match state.active_streams.store.active_mut(key) {
            Some(record) => record,
            None => {
                unsafe { headers::Encoder::discard_selected(owner, selected) };
                return Err(conn::Error::InactiveStream(key));
            }
        };
        let send = match unsafe {
            headers::Encoder::commit_selected(
                owner,
                &mut *ptr::addr_of_mut!((*connection).egress.outbound),
                selected,
            )
        }? {
            ControlFlow::Continue(send) => send,
            ControlFlow::Break(full) => return Ok(ControlFlow::Break(full)),
        };
        let next = send.apply(record.state);
        record.state = next;
        if next == stream::State::Closed {
            state.active_streams.remove_key(key, false);
        }
        Ok(ControlFlow::Continue(()))
    }

    pub fn try_commit(
        &mut self,
        key: stream::Key,
    ) -> Result<ControlFlow<outputs::Full>, conn::Error> {
        let root = ptr::from_mut(&mut *self.conn);
        // SAFETY: this call owns the root before issuing a selected field loan.
        let selected = unsafe { &mut *ptr::addr_of_mut!((*root).egress.headers) }.select(key);
        match selected {
            // SAFETY: the selected field belongs to this unchanged root.
            Some(selected) => unsafe { Self::publish(root, selected) },
            None if self
                .conn
                .state
                .active_streams
                .store
                .active_mut(key)
                .is_none() =>
            {
                Err(conn::Error::InactiveStream(key))
            }
            None => Err(conn::Error::HeaderBusy),
        }
    }

    fn finish(
        &mut self,
        key: stream::Key,
        result: ControlFlow<outputs::Full>,
    ) -> Result<(), conn::Error> {
        match result {
            ControlFlow::Continue(()) => Ok(()),
            ControlFlow::Break(full) => {
                self.discard(key);
                Err(full.into())
            }
        }
    }

    pub fn discard(&mut self, key: stream::Key) -> bool {
        self.conn.egress.headers.discard(key)
    }
}

impl<'d, F, C, A, E> Headers<'_, 'd, crate::ClientRole, F, C, A, E>
where
    F: rules::Policy,
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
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
        let limit = match self.conn.state.settings.peer.max_concurrent_streams {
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
        let send = self.conn.state.settings.peer.initial_window_size;
        let recv = self.conn.state.settings.local.initial_window_size;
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
        let method = encoder.encode(
            outbound,
            key,
            source,
            boundary,
            &self.conn.state.settings.peer,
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
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn respond<S: field::Source>(
        &mut self,
        id: stream::Id,
        source: S,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        let stream = self
            .conn
            .status()
            .stream_key(id)
            .ok_or(conn::Error::UnknownStream(id))?;
        self.respond_key(stream, source, boundary)
    }

    pub fn respond_key<S: field::Source>(
        &mut self,
        stream: stream::Key,
        source: S,
        boundary: Boundary,
    ) -> Result<(), conn::Error> {
        let result = self.try_send(stream, source, boundary)?;
        self.finish(stream, result)
    }
}
