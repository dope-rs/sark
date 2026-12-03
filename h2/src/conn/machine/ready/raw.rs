use core::ptr::NonNull;

use o3::{
    buffer::{resident, storage},
    depot,
};
use sark_core::{
    life::session,
    manifold::{
        server::{self, drain},
        stream::Boundary,
    },
};
use sark_http::field::metadata::section::{rules, state::Selected};

use crate::{
    ServerRole,
    conn::{self, event, machine, registry},
    stream,
};

/// An admitted resident event with exclusive access to its connection.
#[must_use]
#[repr(transparent)]
pub struct Incoming<'a, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
}

impl<'d, 'a, R, F, C, A, E> Incoming<'a, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub(in crate::conn::machine) fn new(
        conn: &'a mut machine::Connection<'d, R, F, C, A, E>,
    ) -> Option<Self> {
        conn.has_event().then_some(Self { conn })
    }

    pub(in crate::conn::machine) fn into_event(
        self,
    ) -> event::Event<'d, R, Selected<F>, F::Block, E> {
        let event = unsafe { depot::raw::RingEdit::front_raw(&mut self.conn.ingress.events.queue) }
            .remove();
        if self.conn.state.lifecycle.is_queued() {
            let terminal = match &event {
                event::Event::Head {
                    stream_id: id,
                    boundary: Boundary::End,
                    ..
                }
                | event::Event::Trailers {
                    stream_id: id,
                    boundary: Boundary::End,
                    ..
                }
                | event::Event::Data {
                    stream_id: id,
                    boundary: Boundary::End,
                    ..
                } => Some((*id, registry::raw::Notice::End)),
                event::Event::StreamReset { stream_id: id, .. } => {
                    Some((*id, registry::raw::Notice::Reset))
                }
                _ => None,
            };
            if let Some((key, notice)) = terminal {
                self.conn.state.active_streams.store.release(key, notice);
            }
        }
        event
    }
}

impl<'d, F, C, E> Incoming<'_, 'd, ServerRole, F, C, rules::RejectPush, E>
where
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
{
    pub(crate) fn rejection(&self) -> Option<&event::Rejected> {
        let queue = &self.conn.ingress.events.queue;
        match unsafe { queue.as_slices().0.get_unchecked(0) } {
            event::Event::StreamReset {
                validation: check, ..
            } => check.as_ref(),
            _ => None,
        }
    }

    pub(crate) fn data_stream(
        &mut self,
    ) -> Option<(stream::Key, NonNull<event::raw::DataPayload<'d>>, Boundary)> {
        let mut front =
            unsafe { depot::raw::RingEdit::front_raw(&mut self.conn.ingress.events.queue) };
        match front.get_mut() {
            event::Event::Data {
                stream_id: id,
                data,
                boundary,
            } => Some((*id, NonNull::from(data), *boundary)),
            _ => None,
        }
    }

    /// # Safety
    /// These DATA fields came from this unchanged loan and all field borrows have ended.
    pub(crate) unsafe fn take_data(
        self,
        key: stream::Key,
        data: NonNull<event::raw::DataPayload<'d>>,
        boundary: Boundary,
    ) -> event::raw::DataPayload<'d> {
        let conn = self.conn;
        let front = unsafe { depot::raw::RingEdit::front_raw(&mut conn.ingress.events.queue) };
        let data = unsafe { data.as_ptr().read() };
        drop(front.into_uninit());
        if conn.state.lifecycle.is_queued() && matches!(boundary, Boundary::End) {
            conn.state
                .active_streams
                .store
                .release(key, registry::raw::Notice::End);
        }
        data
    }
}

impl<'d, F, C, E> drain::Ready for Incoming<'_, 'd, ServerRole, F, C, rules::RejectPush, E>
where
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
{
    type Item = server::Event<'d, machine::Connection<'d, ServerRole, F, C, rules::RejectPush, E>>;

    fn take(self) -> Self::Item {
        match self.into_event() {
            event::Event::Head {
                stream_id: id,
                head,
                boundary,
            } => server::Event::Head {
                message: conn::Message::new(id, boundary),
                head,
            },
            event::Event::Trailers {
                stream_id: id,
                head,
                boundary,
            } => server::Event::Trailers {
                message: conn::Message::new(id, boundary),
                head,
            },
            event::Event::Data {
                stream_id: id,
                data,
                boundary,
            } => server::Event::Data {
                message: conn::Message::new(id, boundary),
                data,
            },
            event::Event::StreamReset {
                stream_id: id,
                error,
                retired,
                ..
            } => server::Event::Reset {
                stream: id,
                reason: error.reason(),
                retired,
            },
            event::Event::EgressRetired { write } => server::Event::Retired(write),
            event::Event::PrefaceComplete => server::Event::Established,
            _ => server::Event::Control,
        }
    }
}

const _: () = assert!(
    core::mem::size_of::<
        Incoming<
            'static,
            'static,
            ServerRole,
            rules::RetainRaw,
            storage::Shared,
            rules::RejectPush,
            event::Retirement,
        >,
    >() == core::mem::size_of::<usize>()
);
