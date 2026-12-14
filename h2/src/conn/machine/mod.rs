use core::{convert::Infallible, marker};

use crate::block::{Initial, Response};
use conn::{
    config, event, ingress,
    outputs::{self, transfer},
};
use o3::buffer::{hold, resident, segments, storage};
use sark_core::http::field::metadata::section::rules;
use sark_core::{
    life::session,
    manifold::{client::io, schedule},
};

use crate::{
    conn,
    frame::{self, numbers, payload},
    hpack::encode,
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
    P = resident::Any,
> {
    pub(super) ingress: ingress::Ingress<'d, R, F, C, E>,
    pub(in crate::conn) protocol: Protocol<'d, R>,
    pub(super) push: marker::PhantomData<fn() -> (A, P)>,
}

impl<'d, R: Initial, F: rules::Policy, A: rules::Push, E: event::Evidence, P: resident::Payer>
    Connection<'d, R, F, storage::Shared<resident::State<'d>>, A, E, P>
{
    pub fn bound(
        mut self,
        budget: resident::Budget<'d, P>,
    ) -> Connection<'d, R, F, storage::Shared<resident::State<'d>>, A, E> {
        self.ingress().bind(budget);
        Connection {
            ingress: self.ingress,
            protocol: self.protocol,
            push: marker::PhantomData,
        }
    }
}

pub struct Protocol<'d, R: Initial> {
    pub(in crate::conn) egress: outputs::Egress<'d>,
    pub(in crate::conn) state: state::State<R>,
}

const _: () = {
    assert!(usize::BITS >= 64);
    assert!(
        isize::MAX as u128 + u32::MAX as u128 * (frame::HEADER_LEN + 4) as u128
            <= usize::MAX as u128
    );
};

impl<'d, R, F, C, A, E, P> Connection<'d, R, F, C, A, E, P>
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

    pub fn ingress(&mut self) -> decoder::Ingress<'_, 'd, R, F, C, A, E, P> {
        decoder::Ingress { conn: self }
    }

    pub fn egress(&mut self) -> streams::Egress<'_, 'd, R> {
        streams::Egress {
            conn: &mut self.protocol,
        }
    }

    pub fn state(&self) -> &state::State<R> {
        &self.protocol.state
    }

    pub fn poll_wake(&mut self) -> Option<schedule::Wake<crate::Key>> {
        self.protocol.state.poll_wake()
    }

    pub fn protocol(&self) -> &Protocol<'d, R> {
        &self.protocol
    }

    pub fn consume(&mut self, bytes: usize) {
        self.protocol.egress.outbound.drain(bytes);
        self.protocol.retry_resets();
    }

    pub fn take_write(
        &mut self,
        buffer: &mut [u8],
    ) -> Result<io::Output<segments::raw::Data<'d, (), Infallible>>, io::Error> {
        self.protocol.retry_resets();
        let write = transfer::take_write(
            &mut self.protocol.egress.outbound,
            &mut self.protocol.state,
            buffer,
        )?;
        self.protocol.retry_resets();
        Ok(write)
    }

    pub fn ping(&mut self, opaque: [u8; 8]) -> Result<(), conn::Error> {
        let wire = payload::Ping {
            ack: frame::Ack::Required,
            opaque,
        }
        .wire_bytes();
        self.protocol.egress.outbound.try_append([&wire])?.commit();
        Ok(())
    }

    pub fn goaway(&mut self, error: numbers::ErrorCode) {
        self.protocol.shutdown(error, ops::Shutdown::Immediate);
    }

    pub fn next_event(&mut self) -> Option<ready::Incoming<'_, 'd, R, F, C, A, E, P>> {
        Some(ready::Incoming {
            event: ready::Incoming::loan(self).ok()?,
        })
    }

    pub fn has_event(&self) -> bool {
        self.ingress.event.get().is_some()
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
    pub fn cancel(&mut self, stream: crate::Key, reason: numbers::ErrorCode) {
        self.egress().cancel(stream, reason);
        self.ingress().discard(stream);
    }
}

impl<R: Initial> Protocol<'_, R> {
    pub fn encoder(&self) -> &encode::Encoder {
        self.egress.headers.hpack()
    }

    pub fn is_idle(&self) -> bool {
        self.egress.headers.is_idle()
    }

    pub(in crate::conn) fn retry_resets(&mut self) {
        self.egress
            .outbound
            .tail()
            .retry(&mut self.state.active_streams);
    }

    fn shutdown(&mut self, error: numbers::ErrorCode, shutdown: ops::Shutdown) {
        if self.state.lifecycle.is_goaway() {
            self.state.lifecycle.mark_goaway(shutdown);
            return;
        }
        let wire = payload::GoAway::terminal(self.state.stream_history.last_peer_id(), error);
        self.egress.outbound.bytes.finish(&wire);
        self.state.lifecycle.mark_goaway(shutdown);
    }

    pub(crate) fn staged(&self) -> hold::Charge {
        self.egress.outbound.payloads.staged()
    }

    pub(crate) fn has_output(&self) -> bool {
        self.egress.outbound.len() != 0 || self.state.active_streams.reset_len() != 0
    }

    pub fn queued(&self) -> usize {
        let resets = self.state.active_streams.reset_len() as u128;
        let pending = resets * (frame::HEADER_LEN + 4) as u128;
        (self.egress.outbound.len() as u128 + pending) as usize
    }

    pub fn output(&self) -> (&[u8], &[u8]) {
        let outbound = &self.egress.outbound;
        let limit = outbound.front_prefix();
        let (first, second) = outbound.bytes.as_slices();
        let left = first.len().min(limit);
        let right = second.len().min(limit - left);
        (&first[..left], &second[..right])
    }
}
