use crate::block::{Initial, Plan};
use o3::buffer::{resident::State, storage::Shared};
use sark_core::http::field::metadata::section::rules;
use sark_core::{life::session, manifold::stream::Section};

use crate::{
    conn::{event, machine},
    stream,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Header {
    pub(crate) stream_id: stream::Nonzero,
    pub(crate) exchange: Option<crate::Key>,
    pub(crate) stage: Stage,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Stage {
    Initial,
    Other,
}

const _: () = assert!(core::mem::size_of::<Stage>() == core::mem::size_of::<bool>());
const _: () = assert!(core::mem::align_of::<Stage>() == core::mem::align_of::<bool>());

impl Header {
    pub(crate) fn has_head<'d, F: rules::Policy, E: event::Evidence>(
        conn: &machine::Connection<'d, Plan, F, Shared<State<'d>>, rules::RejectPush, E>,
        key: crate::Key,
    ) -> bool {
        matches!(conn.ingress.event.get(), Some(event::Event::Head { stream_id, .. }) if *stream_id == key)
    }

    pub(crate) fn read<'d, R, F, C, A, E, P>(
        conn: &machine::Connection<'d, R, F, C, A, E, P>,
    ) -> Option<Self>
    where
        R: Initial,
        F: rules::Policy,
        C: session::Storage + Into<Shared<State<'d>>>,
        A: rules::Push,
        E: event::Evidence,
    {
        use crate::conn::ingress::headers::{Action, Kind};

        let pending = conn.ingress.headers.pending()?;
        let (section, action) = match pending.kind {
            Kind::Headers {
                section, action, ..
            } => (section, action),
            Kind::PushPromise { .. } => {
                return Some(Self {
                    stream_id: pending.stream_id,
                    exchange: None,
                    stage: Stage::Other,
                });
            }
        };
        let exchange = match action {
            Action::Deliver => conn
                .protocol
                .state
                .active_streams
                .store
                .find(pending.stream_id)
                .map(|entry| entry.0),
            Action::Reset(_) => None,
        };
        Some(Self {
            stream_id: pending.stream_id,
            exchange,
            stage: match section {
                Section::Initial => Stage::Initial,
                Section::Trailing => Stage::Other,
            },
        })
    }
}
