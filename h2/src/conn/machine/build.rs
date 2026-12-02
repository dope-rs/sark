use core::marker;

use sark_core::life::session;
use sark_http::{field::metadata::section::rules, payload::compress::dynamic::hash};

use crate::conn::{
    self, config, event,
    ingress::{self, Config, Fields},
    machine::{Connection, ops::state},
    outputs,
    registry::Registry,
};

impl<'d, F, C, E> Connection<'d, crate::ServerRole, F, C, rules::RejectPush, E>
where
    F: rules::Policy,
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    E: event::Evidence,
{
    pub(crate) fn from_runtime_seed(
        config: &config::Validated<crate::ServerRole>,
        seed: hash::Seed,
        preface: ingress::PrefacePhase,
    ) -> Result<Self, conn::Build> {
        let mut connection = Self::from_seed_phase(config, seed, preface)?;
        connection.state.lifecycle.queue_events();
        Ok(connection)
    }

    pub(crate) fn cancel_ingress(
        &mut self,
        key: crate::stream::Key,
        error: crate::frame::numbers::ErrorCode,
    ) -> Option<event::Retirement> {
        self.ingress.events.cancel(key);
        self.state
            .active_streams
            .store
            .release(key, crate::conn::registry::store::Notice::Cancel);
        self.streams().retire(key, error)
    }

    /// # Safety
    /// This is the same key's first prepared duplex response, before any registry transition.
    pub(crate) unsafe fn hold_duplex(&mut self, key: crate::stream::Key) {
        unsafe { self.state.active_streams.store.hold_duplex(key) };
    }

    /// # Safety
    /// The same key's unique DuplexHead/Duplex input has just been consumed.
    pub(crate) unsafe fn release_duplex(&mut self, key: crate::stream::Key) {
        unsafe { self.state.active_streams.store.release_duplex(key) };
    }
}

impl<'d, R, F, C, A, E> Connection<'d, R, F, C, A, E>
where
    R: crate::Role,
    F: rules::Policy,
    C: session::Storage + Into<o3::buffer::storage::Shared<o3::buffer::resident::State<'d>>>,
    A: rules::Push,
    E: event::Evidence,
{
    /// Builds from admitted geometry and an owning hash seed without acquiring entropy.
    pub fn from_seed(config: config::Validated<R>, seed: hash::Seed) -> Result<Self, conn::Build> {
        Self::from_seed_phase(&config, seed, ingress::PrefacePhase::for_role::<R>())
    }

    fn from_seed_phase(
        config: &config::Validated<R>,
        seed: hash::Seed,
        preface: ingress::PrefacePhase,
    ) -> Result<Self, conn::Build> {
        use conn::Build;

        let config::Validated {
            local,
            recv_window_target: recv,
            streams,
            egress,
            hpack,
            buffers,
            marker: _,
        } = *config;
        let streams = Registry::try_new(streams).map_err(Build::Streams)?;
        Ok(Self {
            ingress: ingress::Ingress::try_new(Config {
                capacity: buffers.ingress,
                event_capacity: buffers.event_capacity,
                retention: buffers.retention,
                headers: Fields {
                    plan: buffers.header_plan,
                    decoder: hpack.decoder(),
                    cap: buffers.inbound_header_list_cap,
                    connect: local.enable_connect_protocol,
                },
                preface,
            })
            .map_err(Build::Ingress)?,
            egress: outputs::Egress::try_new::<R>(
                egress,
                buffers.ingress.segments(),
                hpack.encoder(),
                buffers.outbound_headers,
                buffers.header_wire,
                seed,
            )
            .map_err(Build::Egress)?,
            state: state::State::new(local, recv, streams),
            push: marker::PhantomData,
        })
    }
}
