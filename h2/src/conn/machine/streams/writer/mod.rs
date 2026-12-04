use core::{
    convert::Infallible,
    marker::PhantomData,
    ops::ControlFlow,
    ptr::{self, NonNull},
};
use o3::buffer::{self, resident, segments, storage::Shared};
use sark_core::{
    life::{self, owners, session},
    manifold::stream::Boundary,
};
use sark_http::{
    field,
    field::metadata::section::rules,
    owner::{self, cause, evidence},
    payload::response::Method,
};

use crate::{
    conn::{
        self, event, machine,
        machine::streams,
        outputs::{self, headers::Encoded},
        registry,
    },
    frame::{layout, numbers},
    server::response,
    stream,
};

mod data;
mod retained;

pub struct Writer<'a, 'd, R, F, C, A, E, P = stream::Key>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    conn: NonNull<machine::Connection<'d, R, F, C, A, E>>,
    key: P,
    loan: PhantomData<&'a mut machine::Connection<'d, R, F, C, A, E>>,
}

impl<'a, 'd, R, F, C, A, E> Writer<'a, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn new(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
    ) -> Result<Self, conn::Error> {
        conn.state
            .active_streams
            .store
            .record_at(key)
            .ok_or(conn::Error::InactiveStream(key))?;
        Ok(Self {
            conn: NonNull::from(conn),
            key,
            loan: PhantomData,
        })
    }

    pub(crate) fn method(&mut self) -> Result<Method, conn::Error> {
        // SAFETY: this plain writer owns the exclusive root loan and no field loan.
        let streams = &mut unsafe { self.conn.as_mut() }.state.active_streams;
        // SAFETY: new admitted this live key; the private root loan prevents
        // removal, replacement, or another conn operation.
        let row = unsafe {
            registry::raw::Transition::selected(
                &mut streams.store,
                &mut streams.send_wakes,
                self.key,
            )
        };
        row.get()
            .method
            .ok_or(conn::Error::InactiveStream(self.key))
    }

    pub(crate) fn prepare<S: field::Source>(
        mut self,
        source: S,
        boundary: Boundary,
    ) -> Result<Writer<'a, 'd, R, F, C, A, E, NonNull<Encoded>>, (Self, conn::Error)> {
        let selected = 'prepare: {
            // SAFETY: the plain phase exclusively owns the original root.
            let machine::Connection { state, egress, .. } = unsafe { self.conn.as_mut() };
            let streams = &mut state.active_streams;
            // SAFETY: new admitted this exact row under the unchanged root loan.
            let row = unsafe {
                registry::raw::Transition::selected(
                    &mut streams.store,
                    &mut streams.send_wakes,
                    self.key,
                )
            };
            let send = match stream::Sending::new(row.get().state, boundary) {
                Ok(send) => send,
                Err(error) => break 'prepare Err(conn::Error::Transition(self.key.id(), error)),
            };
            egress.headers.prepare(
                Some(&mut egress.outbound),
                source,
                &state.peer,
                stream::raw::Marked::new(self.key, matches!(boundary, Boundary::End)),
                send,
            )
        };
        match selected {
            Ok(key) => Ok(Writer {
                conn: self.conn,
                key,
                loan: PhantomData,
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
        let key = self.key;
        let conn = unsafe { self.conn.as_mut() };
        // SAFETY: this writer retains the original root and the admitted active key.
        unsafe {
            data::parts(
                &mut conn.state,
                &mut conn.egress.outbound,
                key,
                layout::Parts::new(first, second),
                boundary,
                max,
            )
        }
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
        let conn = unsafe { writer.conn.as_mut() };
        // SAFETY: the writer just admitted this key and exclusively holds the root.
        let result = unsafe {
            data::prefixed(
                &mut conn.state,
                &mut conn.egress.outbound,
                key,
                prefix,
                body,
                boundary,
            )
        }?;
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
        use o3::buffer::hold::Charge;

        let parent = ptr::from_mut(pending).cast::<u8>();
        let key = self.key;
        let data = match pending {
            response::raw::Pending::Empty => return Ok(ControlFlow::Continue(0)),
            response::raw::Pending::Inline(body) => {
                let outcome =
                    self.send_parts(body.as_slice(), &[], boundary, streams::Limit::QUANTUM)?;
                if let ControlFlow::Continue(written) = outcome {
                    body.advance(written);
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
                    if body.len() == 0 {
                        *pending = response::raw::Pending::Empty;
                    }
                }
                return Ok(outcome);
            }
            response::raw::Pending::Retained(data) => NonNull::from(data),
        };
        // SAFETY: the matching parent owns this selected Retained field.
        unsafe { retained::send::<STAGED, false, _, _>(self, data, parent, boundary, owner) }
    }

    /// # Safety
    /// data is this same parent's live Some field, selected under one exclusive loan.
    /// No reference into the parent remains live during this call.
    pub(crate) unsafe fn send_data<K: Copy, M: life::Mode<K, stream::Key>>(
        &mut self,
        data: NonNull<segments::raw::Data<'d, (), Infallible>>,
        parent: NonNull<Option<segments::raw::Data<'d, (), Infallible>>>,
        boundary: Boundary,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        unsafe {
            retained::send::<false, true, _, _>(self, data, parent.as_ptr().cast(), boundary, owner)
        }
    }

    pub fn clear(&mut self) -> ControlFlow<()> {
        // SAFETY: the plain phase has no selected field loan.
        unsafe { self.conn.as_mut() }
            .egress
            .headers
            .discard(self.key)
    }

    pub fn finish(self) -> Result<(), conn::Error> {
        let Self { mut conn, key, .. } = self;
        // SAFETY: this consuming plain phase has no field loan.
        let conn = unsafe { conn.as_mut() };
        let streams = &mut conn.state.active_streams;
        // SAFETY: successful writes change stream::State but leave this exact
        // registry record initialized until this consuming terminal.
        let row = unsafe {
            registry::raw::Transition::selected(&mut streams.store, &mut streams.send_wakes, key)
        };
        if row.get().state == stream::State::Closed {
            row.remove(false)?;
        }
        Ok(())
    }

    pub fn reset<V: event::Evidence>(self, error: numbers::ErrorCode) -> Option<V::Retired> {
        let Self { mut conn, key, .. } = self;
        // SAFETY: this consuming plain phase has no field loan.
        let conn = unsafe { conn.as_mut() };
        let streams = &mut conn.state.active_streams;
        // SAFETY: reset consumes the writer before changing its admitted row.
        let row = unsafe {
            registry::raw::Transition::selected(&mut streams.store, &mut streams.send_wakes, key)
        };
        row.reset(
            error,
            &mut streams.pending_reset,
            &mut streams.reset_count,
            false,
        );
        conn.state.retire_reset::<V>(&mut conn.egress, key)
    }

    pub fn headers<S: field::Source>(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
        source: S,
        boundary: Boundary,
        released: &mut bool,
    ) -> Result<(Self, Result<ControlFlow<conn::DataBlock>, conn::Error>), conn::Error> {
        let mut root = NonNull::from(conn);
        // SAFETY: this call owns the original exclusive conn loan.
        let selected = unsafe { root.as_mut() }.egress.headers.select(key);
        match selected {
            Some(selected) => {
                drop(source);
                // SAFETY: select issued the sole field loan from this same root.
                let result = unsafe { Self::selected(root, key, selected) };
                if !matches!(&result, Ok((_, Ok(ControlFlow::Break(_))))) {
                    *released = true;
                }
                result
            }
            None => {
                // SAFETY: no selected field loan exists in this arm.
                let conn = unsafe { root.as_mut() };
                if !conn.egress.headers.is_idle() {
                    return Err(conn::Error::HeaderBusy);
                }
                let writer = Self::new(conn, key)?;
                let (writer, result) = match writer.prepare(source, boundary) {
                    Ok(prepared) => prepared.commit(),
                    Err((writer, error)) => (writer, Err(error)),
                };
                let result = match result {
                    Ok(ControlFlow::Continue(())) => Ok(ControlFlow::Continue(())),
                    Ok(ControlFlow::Break(_)) => Ok(ControlFlow::Break(conn::DataBlock::Egress)),
                    Err(error) if error.is_pressure() => {
                        Ok(ControlFlow::Break(conn::DataBlock::Egress))
                    }
                    Err(error) => Err(error),
                };
                Ok((writer, result))
            }
        }
    }

    pub(crate) fn resume(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
        key: stream::Key,
    ) -> Result<(Self, Result<ControlFlow<conn::DataBlock>, conn::Error>), conn::Error> {
        let mut root = NonNull::from(conn);
        // SAFETY: this call owns the original exclusive conn loan.
        let selected = unsafe { root.as_mut() }.egress.headers.select(key);
        match selected {
            Some(selected) => {
                // SAFETY: select issued the sole field loan from this same root.
                unsafe { Self::selected(root, key, selected) }
            }
            None => {
                // SAFETY: no selected field loan exists in this arm.
                unsafe { root.as_mut() }
                    .state
                    .active_streams
                    .store
                    .record_at(key)
                    .ok_or(conn::Error::InactiveStream(key))?;
                Err(conn::Error::HeaderBusy)
            }
        }
    }

    /// # Safety
    /// conn owns the original exclusive loan for 'a, and selected is
    /// its live prepared field for key. No whole-root reference remains live.
    unsafe fn selected(
        conn: NonNull<machine::Connection<'d, R, F, C, A, E>>,
        key: stream::Key,
        selected: NonNull<Encoded>,
    ) -> Result<(Self, Result<ControlFlow<conn::DataBlock>, conn::Error>), conn::Error> {
        // SAFETY: registry state is disjoint from the selected header field.
        let state = unsafe { &*ptr::addr_of!((*conn.as_ptr()).state) };
        if state.active_streams.store.record_at(key).is_none() {
            unsafe {
                Encoded::discard(ptr::addr_of_mut!((*conn.as_ptr()).egress.headers), selected);
            }
            return Err(conn::Error::InactiveStream(key));
        }
        let prepared = Writer {
            conn,
            key: selected,
            loan: PhantomData,
        };
        let (writer, result) = prepared.commit();
        let result = match result {
            Ok(ControlFlow::Continue(())) => Ok(ControlFlow::Continue(())),
            Ok(ControlFlow::Break(_)) => Ok(ControlFlow::Break(conn::DataBlock::Egress)),
            Err(error) => Err(error),
        };
        Ok((writer, result))
    }
}

impl<'a, 'd, R, F, C, A, E> Writer<'a, 'd, R, F, C, A, E, NonNull<Encoded>>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub(crate) fn commit(
        self,
    ) -> (
        Writer<'a, 'd, R, F, C, A, E>,
        Result<ControlFlow<outputs::Full>, conn::Error>,
    ) {
        // SAFETY: this phase owns the sole selected field loan.
        let key = unsafe { self.key.as_ref() }.stream();
        let result = unsafe {
            Encoded::commit(
                ptr::addr_of_mut!((*self.conn.as_ptr()).egress.headers),
                &mut *ptr::addr_of_mut!((*self.conn.as_ptr()).egress.outbound),
                self.key,
            )
        };
        let mut writer = Writer {
            conn: self.conn,
            key,
            loan: PhantomData,
        };
        let result = match result {
            Ok(ControlFlow::Continue(send)) => {
                // SAFETY: publication ended the selected field loan. This writer
                // still owns the original admitted registry row.
                let streams = &mut unsafe { writer.conn.as_mut() }.state.active_streams;
                let mut row = unsafe {
                    registry::raw::Transition::selected(
                        &mut streams.store,
                        &mut streams.send_wakes,
                        key,
                    )
                };
                let state = &mut row.active().state;
                *state = send.apply(*state);
                Ok(ControlFlow::Continue(()))
            }
            Ok(ControlFlow::Break(full)) => Ok(ControlFlow::Break(full)),
            Err(error) => Err(error),
        };
        (writer, result)
    }

    pub(crate) fn discard(self) -> Writer<'a, 'd, R, F, C, A, E> {
        // SAFETY: this phase owns the sole selected field loan.
        let key = unsafe { self.key.as_ref() }.stream();
        unsafe {
            Encoded::discard(
                ptr::addr_of_mut!((*self.conn.as_ptr()).egress.headers),
                self.key,
            );
        }
        Writer {
            conn: self.conn,
            key,
            loan: PhantomData,
        }
    }
}

impl<'a, 'd, R, F, C, A, E> TryFrom<(&'a mut machine::Connection<'d, R, F, C, A, E>, stream::Key)>
    for Writer<'a, 'd, R, F, C, A, E>
where
    R: crate::Role,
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
