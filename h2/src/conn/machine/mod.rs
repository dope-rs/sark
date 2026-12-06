use core::marker;

use crate::block::{Initial, Response};
use conn::{config, event, ingress, outputs};
use o3::buffer::{resident, segments, storage};
use sark_core::{life::session, manifold::schedule};
use sark_http::field::metadata::section::rules;

use crate::{
    conn,
    frame::{self, numbers},
    hpack::encode,
    stream,
};

pub mod decoder;
pub(crate) mod header;
pub mod ops;
pub mod ready;
pub mod streams;

use ops::state;

pub struct Connection<
    'd,
    R: Initial,
    F: rules::Policy = rules::RetainRaw,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>> = storage::Shared,
    A: rules::Push = rules::RejectPush,
    E: event::Evidence = event::Retirement,
> {
    pub(super) ingress: ingress::Ingress<'d, R, F, C, E>,
    pub(in crate::conn) egress: outputs::Egress<'d>,
    pub(in crate::conn) state: state::State<R>,
    pub(super) push: marker::PhantomData<fn() -> A>,
}

const _: () = {
    assert!(usize::BITS >= 64);
    assert!(
        isize::MAX as u128 + u32::MAX as u128 * (frame::HEADER_LEN + 4) as u128
            <= usize::MAX as u128
    );
};

impl<'d, R, F, C, A, E> Connection<'d, R, F, C, A, E>
where
    R: Initial,
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    pub fn try_new() -> Result<Self, config::Error> {
        Self::with_config(config::Config::default())
    }

    pub fn with_config(config: config::Config) -> Result<Self, config::Error> {
        config::Validated::new(config)?
            .open()
            .map_err(config::Error::Build)
    }

    pub fn ingress(&mut self) -> decoder::raw::Ingress<'_, 'd, R, F, C, A, E> {
        decoder::raw::Ingress { conn: self }
    }

    pub fn control(&mut self) -> ops::Control<'_, 'd, R, F, C, A, E> {
        ops::Control { conn: self }
    }

    pub fn transfer(&mut self) -> ops::Transfer<'_, 'd, R, F, C, A, E> {
        ops::Transfer::new(self)
    }

    pub(crate) fn ingress_root(
        &self,
    ) -> &segments::raw::Header<storage::NonEmpty<storage::Shared<resident::State<'d>>>> {
        self.ingress.input.root()
    }

    pub fn poll_wake(&mut self) -> Option<schedule::Wake<stream::Key>> {
        self.state.poll_wake()
    }

    pub fn streams(&mut self) -> streams::raw::Set<'_, 'd, R, F, C, A, E> {
        streams::raw::Set { conn: self }
    }

    pub fn output(&self) -> (&[u8], &[u8]) {
        let outbound = &self.egress.outbound;
        let limit = outbound.front_prefix();
        let (first, second) = outbound.bytes.as_slices();
        let left = first.len().min(limit);
        let right = second.len().min(limit - left);
        (&first[..left], &second[..right])
    }

    pub fn queued(&self) -> usize {
        let resets = self.state.active_streams.reset_len() as u128;
        let pending = resets * (frame::HEADER_LEN + 4) as u128;
        (self.egress.outbound.len() as u128 + pending) as usize
    }

    pub fn encoder(&self) -> &encode::Encoder {
        self.egress.headers.hpack()
    }

    pub fn next_event(&mut self) -> Option<ready::raw::Incoming<'_, 'd, R, F, C, A, E>> {
        ready::raw::Incoming::new(self)
    }

    pub fn has_event(&self) -> bool {
        self.ingress.event.get().is_some()
    }

    pub fn status(&self) -> &state::State<R> {
        &self.state
    }

    pub fn is_blocked(&self) -> bool {
        self.ingress.decoder_blocked
    }
}

impl<'d, F, C> Connection<'d, Response, F, C>
where
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
{
    pub fn cancel(&mut self, stream: stream::Key, reason: numbers::ErrorCode) {
        self.streams().cancel(stream, reason);
        if let Some(pending) = self.ingress.event.occupied()
            && matches!(
                pending.get(),
                event::Event::Head { stream_id, .. }
                    | event::Event::Trailers { stream_id, .. }
                    | event::Event::Data { stream_id, .. }
                    | event::Event::StreamReset { stream_id, .. }
                    if *stream_id == stream
            )
        {
            pending.clear();
        }
    }
}
