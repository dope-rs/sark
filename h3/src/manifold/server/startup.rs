//! Validated H3 startup plans and their exact failures.

use std::{net::SocketAddr, num::NonZero};

use dope::core::driver::settings::{self, claim, errors};
use dope::core::io::datagram;
use dope::manifold::timing::{Balanced, Policy};
use dope_quic::{
    conn::life::options,
    proto::{cid, param},
    runtime::{
        endpoint::{self, config, server},
        mux::{app, builder, manage},
        receive, routing,
    },
    rustls::ServerConfig,
    wire::varint::Width,
};
use o3::depot::capacity;
use sark_core::{body::credit, route::fault::Full};

use crate::{
    conn::{io::Control, options::plan},
    manifold::server::{Config, ConfigError, Writes},
};

#[derive(Debug)]
pub enum BindError<E> {
    Application(E),
    Endpoint(endpoint::BindError),
}

#[derive(Debug)]
pub enum PrepareError {
    Application(ConfigError),
    Endpoint(endpoint::PlanError),
}

#[derive(Debug)]
pub enum TransportError {
    Window { frame: usize, bytes: usize },
    Writes(Full),
    Parameters(param::Error),
    Options(options::Invalid),
    Rotation(cid::Error),
}

pub struct Setup {
    writes: Writes,
    pub(in crate::manifold::server) protocol: plan::Config,
    pub(in crate::manifold::server) chunks: capacity::Count,
    pub(in crate::manifold::server) request: credit::Limits,
    pub(in crate::manifold::server) connection: credit::Limits,
}

impl Setup {
    pub fn try_new(config: Config) -> Result<Self, ConfigError> {
        let protocol = plan::Config::new(config.protocol).map_err(ConfigError::Protocol)?;
        let chunks = capacity::Count::try_from(config.max_connection_body_chunks)
            .map_err(ConfigError::Chunks)?;
        Ok(Self {
            writes: config.writes,
            protocol,
            chunks,
            request: credit::Limits::new(config.max_request_body_bytes, config.max_body_chunks),
            connection: credit::Limits::new(
                config.max_connection_body_bytes,
                config.max_connection_body_chunks,
            ),
        })
    }

    /// Sizes native QUIC for this HTTP/3 server and its authenticated connections.
    pub fn transport(
        &self,
        capacity: NonZero<usize>,
        security: options::Security,
    ) -> Result<(options::Options, config::Config), TransportError> {
        let streams = self.protocol.stream_plan().capacity().get();
        let uni = (streams / 2).max(<Control<'_, '_>>::STREAMS);
        let requests = streams.saturating_sub(uni).max(1);
        let (bytes, frame) = self.protocol.windows();
        let Some(wire) = frame
            .checked_add(2 * Width::Eight as usize)
            .filter(|wire| *wire <= bytes)
        else {
            return Err(TransportError::Window { frame, bytes });
        };
        let limit = self.protocol.write_limit();
        let funded = match self.writes {
            Writes::Headers => limit,
            Writes::WithData => limit / 2,
        };
        if funded == 0 {
            return Err(TransportError::Writes(Full {
                used: 0,
                added: 2,
                limit,
            }));
        }
        let mut config = options::Config::default();
        let idle = Balanced::IDLE_WINDOW.get();
        config.path.params = param::Set::builder()
            .cid_limit(options::Path::CID_LIMIT)
            .idle_ms(idle.as_millis() as u64)
            .initial_data(bytes as u64)
            .local_bidi(0)
            .remote_bidi(wire as u64)
            .stream_uni(wire.max(1024).min(bytes) as u64)
            .bidi_count(requests.min(funded) as u64)
            .uni_count(uni as u64)
            .try_build()
            .map_err(TransportError::Parameters)?;
        config.streams.local_bidi = 0;
        config.streams.local_uni = <Control<'_, '_>>::STREAMS;
        config.security = security;
        let options = options::Options::try_from(config).map_err(TransportError::Options)?;
        let output = builder::Plan::standard();
        let receive = <Balanced as settings::Profile>::RECEIVE;
        let endpoint = config::Config {
            max_conns: capacity.get(),
            outgoing_capacity: output.outgoing(),
            outgoing_bytes_capacity: output.bytes(),
            packet_buffer_slots: receive.buffers().into_nonzero().get().into(),
            packet_buffer_bytes: receive.buffer_len().into_nonzero().get(),
            cid_rotation: cid::Rotation::try_periodic(idle * 2, app::BATCH_QUANTUM)
                .map_err(TransportError::Rotation)?,
            opening_lifetime: Some(Balanced::IDLE_WINDOW),
        };
        Ok((options, endpoint))
    }
}

/// Validated H3 and QUIC startup authority for one driver route.
#[must_use = "an H3 plan must be bound to its generated application"]
pub struct Plan<
    'g,
    const ID: u8,
    R: receive::Policy = receive::Retained,
    Q: routing::LocalRoute = routing::Plain,
> {
    pub endpoint: server::Plan<'g, ID, R, Q>,
    pub config: Setup,
}

impl<const ID: u8> Plan<'_, ID> {
    pub fn try_new(
        bind: SocketAddr,
        tls: ServerConfig,
        conn: options::Options,
        ep: config::Config,
        app: Config,
    ) -> Result<Self, PrepareError> {
        let config = Setup::try_new(app).map_err(PrepareError::Application)?;
        let endpoint = server::Plan::new(bind, tls, conn, ep).map_err(PrepareError::Endpoint)?;
        Ok(Self { endpoint, config })
    }
}

impl<'g, const ID: u8, R: receive::Policy, Q: routing::LocalRoute> Plan<'g, ID, R, Q> {
    /// Uses native datagram segmentation when the platform supports it.
    pub fn native(
        endpoint: server::Plan<'g, ID, R, Q>,
        config: Setup,
    ) -> Result<Self, manage::GsoError> {
        let endpoint = if datagram::GSO_LIMITS.is_some() {
            endpoint.enable_gso()?
        } else {
            endpoint
        };
        Ok(Self { endpoint, config })
    }

    /// Adds validated H3 limits to an existing QUIC plan without rebuilding its authority.
    pub fn try_from(
        endpoint: server::Plan<'g, ID, R, Q>,
        app: Config,
    ) -> Result<Self, ConfigError> {
        Ok(Self {
            endpoint,
            config: Setup::try_new(app)?,
        })
    }
}

impl<'g, const ID: u8, R: receive::Policy, Q: routing::LocalRoute> AsRef<server::Plan<'g, ID, R, Q>>
    for Plan<'g, ID, R, Q>
{
    fn as_ref(&self) -> &server::Plan<'g, ID, R, Q> {
        &self.endpoint
    }
}

impl<const ID: u8, R: receive::Policy, Q: routing::LocalRoute> settings::Resource
    for Plan<'_, ID, R, Q>
{
    type Domains = <endpoint::Plan<ID, R> as settings::Resource>::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        settings::Resource::include_in(self.endpoint.as_ref(), needs)
    }
}
