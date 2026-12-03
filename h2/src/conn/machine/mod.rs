use core::marker;

use conn::{Message, config, event, ingress, outputs};
use o3::buffer::{resident, segments, storage};
use sark_core::{
    life::session,
    manifold::{client::event::Reset, schedule, server},
};
use sark_http::{
    field::metadata::section::{rules, state::Selected},
    payload::compress::dynamic::hash,
};

use crate::{
    ClientRole, ServerRole, conn,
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
    R: crate::Role,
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
    R: crate::Role,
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

    pub fn ingress(&mut self) -> decoder::Ingress<'_, 'd, R, F, C, A, E> {
        decoder::Ingress { conn: self }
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

    pub fn has_event(&self) -> bool {
        !self.ingress.events.is_empty()
    }

    pub fn status(&self) -> &state::State<R> {
        &self.state
    }

    pub fn is_blocked(&self) -> bool {
        self.ingress.decoder_blocked
    }
}

impl<'d, F, C, E> Connection<'d, ServerRole, F, C, rules::RejectPush, E>
where
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
{
    pub(crate) fn from_runtime(
        config: &config::Validated<ServerRole>,
        seed: hash::Seed,
        preface: ingress::PrefacePhase,
    ) -> Result<Self, conn::Build> {
        let mut conn: Self = config.build(seed, preface)?;
        conn.state.lifecycle.queue_events();
        Ok(conn)
    }
}

impl<'d, F, C> Connection<'d, ClientRole, F, C>
where
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
{
    pub fn cancel(&mut self, stream: stream::Key, reason: numbers::ErrorCode) {
        self.streams().cancel(stream, reason);
        self.ingress.events.cancel(stream);
    }
}

impl<'d, F, C, E> server::Connection<'d> for Connection<'d, ServerRole, F, C, rules::RejectPush, E>
where
    F: rules::Policy,
    C: session::Storage + Into<storage::Shared<resident::State<'d>>>,
    E: event::Evidence,
{
    type Owner = C;
    type Key = stream::Key;
    type Block = conn::DataBlock;
    type Message = Message;
    type Fields = F::Block;
    type Selection = Selected<F>;
    type Data = event::raw::DataPayload<'d>;
    type Retired = E::Retired;
    type Ready<'a>
        = ready::raw::Incoming<'a, 'd, ServerRole, F, C, rules::RejectPush, E>
    where
        Self: 'a;

    fn ready(&mut self) -> Option<Self::Ready<'_>> {
        ready::raw::Incoming::new(self)
    }

    fn reset(&mut self, stream: Self::Key, reason: Reset) {
        self.streams()
            .cancel(stream, numbers::ErrorCode::from_reason(reason))
    }

    fn fail(&mut self) {
        self.control().goaway(numbers::ErrorCode::InternalError)
    }
}
