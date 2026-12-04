use core::ptr::{self, NonNull};

use o3::{
    buffer::{resident, storage},
    mem,
};
use sark_core::life::session;
use sark_http::field::metadata::section::{rules, state::Selected};

use crate::{
    ServerRole,
    conn::{event, machine, registry},
    stream,
};

/// An admitted resident event with exclusive access to its connection.
#[must_use]
pub struct Incoming<'a, 'd, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    conn: NonNull<machine::Connection<'d, R, F, C, A, E>>,
    event: mem::raw::Occupied<'a, event::Event<'d, R, Selected<F>, F::Block, E>>,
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
        let conn = NonNull::from(conn);
        // SAFETY: this original root remains exclusively borrowed through event.
        let cell = unsafe { &mut *ptr::addr_of_mut!((*conn.as_ptr()).ingress.event) };
        let event = cell.occupied()?;
        Some(Self { conn, event })
    }

    pub fn get(&self) -> &event::Event<'d, R, Selected<F>, F::Block, E> {
        self.event.get()
    }

    pub fn discard(self) -> &'a mut machine::Connection<'d, R, F, C, A, E> {
        use sark_core::manifold::stream::Boundary;
        let notice = if matches!(crate::Endpoint::of::<R>(), crate::Endpoint::Server) {
            match self.event.get() {
                event::Event::Head {
                    stream_id: key,
                    boundary: Boundary::End,
                    ..
                }
                | event::Event::Trailers {
                    stream_id: key,
                    boundary: Boundary::End,
                    ..
                }
                | event::Event::Data {
                    stream_id: key,
                    boundary: Boundary::End,
                    ..
                } => Some((*key, registry::raw::Notice::End)),
                event::Event::StreamReset { stream_id: key, .. } => {
                    Some((*key, registry::raw::Notice::Reset))
                }
                _ => None,
            }
        } else {
            None
        };
        let Self { mut conn, event } = self;
        event.clear();
        // SAFETY: clear consumed the event and its loan before original-root reentry.
        let conn = unsafe { conn.as_mut() };
        if let Some((key, notice)) = notice {
            conn.state.active_streams.store.release(key, notice);
        }
        conn
    }

    /// # Safety
    /// Preserve the decoded variant, stream, boundary, and terminal metadata.
    /// Consume owned fields once; then access no whole event and finish before root reentry.
    pub unsafe fn get_mut(&mut self) -> &mut event::Event<'d, R, Selected<F>, F::Block, E> {
        self.event.get_mut()
    }

    /// # Safety
    /// Consume every owned field once and end its loans before this call and app cleanup before reentry.
    /// ServerRole key/RESET must name the decoded terminal notice; other roles pass None/false.
    pub unsafe fn finish<const RESET: bool>(
        self,
        key: Option<stream::Key>,
    ) -> &'a mut machine::Connection<'d, R, F, C, A, E> {
        let Self { mut conn, event } = self;
        // SAFETY: the caller consumed all owned fields through this admitted place.
        drop(unsafe { event.into_uninit() });
        // SAFETY: None is published and all field loans ended before root reentry.
        let conn = unsafe { conn.as_mut() };
        if matches!(crate::Endpoint::of::<R>(), crate::Endpoint::Server)
            && let Some(key) = key
        {
            let notice = if RESET {
                registry::raw::Notice::Reset
            } else {
                registry::raw::Notice::End
            };
            conn.state.active_streams.store.release(key, notice);
        }
        conn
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
    >() == 2 * core::mem::size_of::<usize>()
);
