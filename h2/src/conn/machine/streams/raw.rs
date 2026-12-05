use std::{convert::Infallible, ops::ControlFlow, ptr::NonNull};

use o3::{
    buffer::{resident, segments, storage},
    mem::slot,
};
use sark_core::{
    body::credit,
    life::{self, owners, session},
    manifold::stream::Boundary,
};
use sark_http::{field::metadata::section::rules, owner::cause};

use crate::{
    conn::{
        self, event, machine,
        machine::streams::{Headers, Limit, Writer, writer},
        outputs::{Full, headers},
        registry::{self, record::Notice},
    },
    frame::numbers,
    stream,
};

#[repr(transparent)]
pub struct Set<
    'a,
    'd,
    R: crate::Role,
    F: rules::Policy = rules::RetainRaw,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>> = storage::Shared,
    A: rules::Push = rules::RejectPush,
    E: event::Evidence = event::Retirement,
> {
    pub(in crate::conn::machine) conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
}

const _: () = {
    use core::mem::{align_of, size_of};

    assert!(size_of::<Set<'_, '_, crate::ClientRole>>() == size_of::<usize>());
    assert!(align_of::<Set<'_, '_, crate::ClientRole>>() == align_of::<usize>());
};

pub(super) fn finish<'d, R, F, C, A, E>(
    writer: Writer<'_, 'd, R, F, C, A, E>,
) -> Result<(), conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    let streams = &mut writer.conn.state.active_streams;
    // SAFETY: the writer's original exclusive loan keeps this selected row active until removal.
    let row = unsafe {
        registry::raw::Transition::selected(&mut streams.store, &mut streams.send_wakes, writer.key)
    };
    if row.get().state == stream::State::Closed {
        row.remove(false)?;
    }
    Ok(())
}

pub(super) fn reset<'d, V: event::Evidence, R, F, C, A, E>(
    writer: Writer<'_, 'd, R, F, C, A, E>,
    error: numbers::ErrorCode,
) -> Option<V::Retired>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    let conn = writer.conn;
    let streams = &mut conn.state.active_streams;
    // SAFETY: consuming the writer ends all loans before changing this same active row.
    let row = unsafe {
        registry::raw::Transition::selected(&mut streams.store, &mut streams.send_wakes, writer.key)
    };
    row.reset(
        error,
        &mut streams.pending_reset,
        &mut streams.reset_count,
        false,
    );
    conn.state.retire_reset::<V>(&mut conn.egress, writer.key)
}

pub(super) fn publish<'d, R, F, C, A, E>(
    writer: &mut Writer<'_, 'd, R, F, C, A, E, true>,
) -> Result<ControlFlow<Full, stream::Sending>, conn::Error>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    let egress = &mut writer.conn.egress;
    // SAFETY: only fresh preparation or the matching held block issues this phase.
    // Its connection loan precludes another publication and preserves a direct ring tail.
    unsafe { headers::raw::commit(&mut egress.headers, &mut egress.outbound, writer.key) }
}

impl<'a, 'd, R, F, C, A, E> Set<'a, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn headers(&mut self) -> Headers<'_, 'd, R, F, C, A, E> {
        Headers {
            conn: &mut *self.conn,
        }
    }

    /// Schedules a reset, returning the original key if it is no longer active.
    pub fn try_cancel(
        &mut self,
        key: stream::Key,
        error: numbers::ErrorCode,
    ) -> Result<(), stream::Key> {
        match self.conn.state.active_streams.begin_reset(key, error) {
            registry::raw::Begin::Started => {
                let _ = self
                    .conn
                    .state
                    .retire_reset::<event::Ignore>(&mut self.conn.egress, key);
                Ok(())
            }
            registry::raw::Begin::Inactive => Err(key),
        }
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
        let writer = self
            .conn
            .streams()
            .by_id(id)
            .ok_or(conn::Error::UnknownStream(id))?;
        Self::write(writer, first, second, boundary, Limit::MAX)
    }

    pub(super) fn by_id(self, id: stream::Id) -> Option<Writer<'a, 'd, R, F, C, A, E>> {
        let key = self.conn.state.active_streams.store.key(id.nonzero()?)?;
        Writer::checked(self.conn, key)
    }

    pub fn try_to(
        &mut self,
        key: stream::Key,
        first: &[u8],
        second: &[u8],
        boundary: Boundary,
        max: Limit,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        Self::write(Writer::new(self.conn, key)?, first, second, boundary, max)
    }

    fn write(
        mut writer: Writer<'_, 'd, R, F, C, A, E>,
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
}

impl<'d, F, E>
    Set<'_, 'd, crate::ServerRole, F, storage::Shared<resident::State<'d>>, rules::RejectPush, E>
where
    F: rules::Policy,
    E: event::Evidence,
{
    /// # Safety
    /// The selected body is the still-live Some field of the same exclusively held duplex output.
    pub(crate) unsafe fn duplex<K: Copy, M: life::Mode<K, stream::Key>>(
        &mut self,
        key: stream::Key,
        child: NonNull<segments::raw::Data<'d, (), Infallible>>,
        parent: NonNull<Option<segments::raw::Data<'d, (), Infallible>>>,
        boundary: Boundary,
        owner: &mut owners::Sink<'_, K, M>,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        let mut writer = Writer::new(self.conn, key)?;
        unsafe {
            writer::raw::send::<false, true, _, _>(
                (&mut writer).into(),
                child,
                parent.as_ptr().cast(),
                boundary,
                owner,
            )
        }
    }

    pub fn retire(
        &mut self,
        key: stream::Key,
        error: numbers::ErrorCode,
    ) -> Option<event::Retirement> {
        match self.conn.state.active_streams.begin_reset(key, error) {
            registry::raw::Begin::Started => self
                .conn
                .state
                .retire_reset::<event::Retirement>(&mut self.conn.egress, key),
            registry::raw::Begin::Inactive => None,
        }
    }

    /// # Safety
    /// HEAD and DUPLEX describe this selected output on this connection and key.
    /// A duplex output owns the key's outstanding duplex reservation.
    pub unsafe fn release<
        I,
        O,
        C: Copy,
        M,
        const HEAD: bool,
        const DUPLEX: bool,
        const LOCAL: bool,
        const CLOSED: bool,
    >(
        mut self,
        input: credit::raw::Loan<slot::Occupied<'_, I>, O>,
        owner: C,
        key: stream::Key,
        mode: &mut M,
        code: numbers::ErrorCode,
    ) where
        O: credit::Origin,
        M: life::Mode<C, stream::Key>,
    {
        if LOCAL && !CLOSED {
            if let Some(write) = self.retire(key, code) {
                write.release(mode, owner, cause::Staging::Reset);
            }
        }
        if HEAD {
            let _ = self.headers().discard(key);
        }
        drop(input);
        if DUPLEX {
            unsafe { self.unhold(key) };
        }
    }

    pub(crate) fn cancel_input(
        &mut self,
        key: stream::Key,
        error: numbers::ErrorCode,
    ) -> Option<event::Retirement> {
        if let Some(event) = self.conn.ingress.event.occupied()
            && matches!(
                event.get(),
                event::Event::Head { stream_id: id, .. }
                    | event::Event::Trailers { stream_id: id, .. }
                    | event::Event::Data { stream_id: id, .. }
                    | event::Event::StreamReset { stream_id: id, .. }
                    if *id == key
            )
        {
            event.clear();
        }
        self.conn
            .state
            .active_streams
            .store
            .release(key, Notice::Cancel);
        self.retire(key, error)
    }

    /// # Safety
    /// This is the same key's first prepared duplex response, before any registry transition.
    pub(crate) unsafe fn hold(&mut self, key: stream::Key) {
        unsafe { self.conn.state.active_streams.hold(key) };
    }

    /// # Safety
    /// The same key's unique DuplexHead/Duplex input has just been consumed.
    pub(crate) unsafe fn unhold(&mut self, key: stream::Key) {
        unsafe { self.conn.state.active_streams.unhold(key) };
    }
}
