use std::ops::ControlFlow;

use o3::{
    buffer::{resident, storage},
    mem::slot,
};
use sark_core::{
    body::credit,
    life::{self, session},
    manifold::stream::Boundary,
};
use sark_http::{field::metadata::section::rules, owner::cause};

use crate::{
    conn::{
        self, event, machine,
        machine::streams::{Headers, Limit, Writer},
        registry,
    },
    frame::{layout, numbers},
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

impl<'d, R, F, C, A, E> Set<'_, 'd, R, F, C, A, E>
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
        let key = self
            .conn
            .status()
            .streams()
            .get(id)
            .map(|(key, _)| key)
            .ok_or(conn::Error::UnknownStream(id))?;
        self.try_to(key, data, &[], boundary, Limit::MAX)
    }

    pub fn try_parts(
        &mut self,
        id: stream::Id,
        first: &[u8],
        second: &[u8],
        boundary: Boundary,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        let key = self
            .conn
            .status()
            .streams()
            .get(id)
            .map(|(key, _)| key)
            .ok_or(conn::Error::UnknownStream(id))?;
        self.try_to(key, first, second, boundary, Limit::MAX)
    }

    pub fn try_to(
        &mut self,
        key: stream::Key,
        first: &[u8],
        second: &[u8],
        boundary: Boundary,
        max: Limit,
    ) -> Result<ControlFlow<conn::DataBlock, usize>, conn::Error> {
        let mut writer = Writer::new(self.conn, key)?;
        let sent = writer.send_parts(first, second, boundary, max)?;
        if matches!(sent, ControlFlow::Continue(_)) {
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
            .release(key, registry::raw::Notice::Cancel);
        self.retire(key, error)
    }

    /// # Safety
    /// This is the same key's first prepared duplex response, before any registry transition.
    pub(crate) unsafe fn hold(&mut self, key: stream::Key) {
        unsafe { self.conn.state.active_streams.store.hold(key) };
    }

    /// # Safety
    /// The same key's unique DuplexHead/Duplex input has just been consumed.
    pub(crate) unsafe fn unhold(&mut self, key: stream::Key) {
        unsafe { self.conn.state.active_streams.store.unhold(key) };
    }
}

/// # Safety
/// `length` must not exceed the byte sum of these unchanged source slices.
pub(super) unsafe fn parts(source: layout::Parts<'_>, length: usize) -> (&[u8], &[u8]) {
    let split = length.min(source.first.len());
    // SAFETY: the admitted sum covers length; split lies in first and the
    // remainder lies in second. Both output borrows retain the source lifetime.
    unsafe {
        (
            source.first.get_unchecked(..split),
            source.second.get_unchecked(..length - split),
        )
    }
}
