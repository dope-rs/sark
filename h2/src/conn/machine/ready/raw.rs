use core::ptr::NonNull;

use o3::depot::raw::RingEdit;
use sark_core::{
    life::session,
    manifold::{server::drain, stream::Boundary},
};
use sark_http::field::metadata::section::{rules, state::Selected};

use crate::conn::{
    event,
    machine::ready::{Incoming, Ready},
    registry::store::Notice,
};

impl<'d, R, F, C, A, E> AsRef<event::Event<'d, R, Selected<F>, F::Block, E>>
    for Incoming<'_, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    fn as_ref(&self) -> &event::Event<'d, R, Selected<F>, F::Block, E> {
        let queue = &self.0.ingress.events.queue;
        // SAFETY: construction admitted the nonempty queue; this exclusive
        // connection loan prevents any mutation of its initialized front.
        unsafe { queue.as_slices().0.get_unchecked(0) }
    }
}

impl<'d, R, F, C, A, E> drain::Ready for Incoming<'_, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    type Item = event::Event<'d, R, Selected<F>, F::Block, E>;

    fn take(self) -> Self::Item {
        // SAFETY: this consumes the same exclusive nonempty connection loan
        // admitted by Incoming::new; no operation can invalidate its front.
        let event = unsafe { self.0.ingress.events.queue.front_raw() }.remove();
        if self.0.state.lifecycle.keeps_events() {
            let terminal = match &event {
                event::Event::Head {
                    stream_id,
                    boundary: Boundary::End,
                    ..
                }
                | event::Event::Trailers {
                    stream_id,
                    boundary: Boundary::End,
                    ..
                }
                | event::Event::Data {
                    stream_id,
                    boundary: Boundary::End,
                    ..
                } => Some((*stream_id, Notice::End)),
                event::Event::StreamReset { stream_id, .. } => Some((*stream_id, Notice::Reset)),
                _ => None,
            };
            if let Some((key, notice)) = terminal {
                self.0.state.active_streams.store.release(key, notice);
            }
        }
        event
    }
}

impl<'d, F, C, E> Ready<'_, 'd, F, C, E>
where
    F: rules::Policy,
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    E: event::Evidence,
{
    pub(crate) fn data_stream(
        &mut self,
    ) -> Option<(
        crate::stream::Key,
        NonNull<event::DataPayload<'d>>,
        Boundary,
    )> {
        // SAFETY: Ready retains the exclusive admitted nonempty event queue.
        let mut front = unsafe { self.0.0.ingress.events.queue.front_raw() };
        match front.get_mut() {
            event::Event::Data {
                stream_id,
                data,
                boundary,
            } => Some((*stream_id, NonNull::from(data), *boundary)),
            _ => None,
        }
    }

    /// # Safety
    /// These DATA fields came from this unchanged Ready and all field borrows have ended.
    pub(crate) unsafe fn take_data(
        self,
        key: crate::stream::Key,
        data: NonNull<event::DataPayload<'d>>,
        boundary: Boundary,
    ) -> event::DataPayload<'d> {
        let connection = self.0.0;
        // The front is admitted while its Event is still initialized.
        let front = unsafe { connection.ingress.events.queue.front_raw() };
        // No whole Event reference is issued after this final field read.
        let data = unsafe { data.as_ptr().read() };
        drop(front.into_uninit());
        if connection.state.lifecycle.keeps_events() && matches!(boundary, Boundary::End) {
            connection
                .state
                .active_streams
                .store
                .release(key, Notice::End);
        }
        data
    }
}
