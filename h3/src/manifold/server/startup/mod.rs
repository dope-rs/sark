//! Validated H3 startup plans and their exact failures.

use std::net::SocketAddr;

use dope::core::driver::settings::{self, claim, errors};
use dope_quic::{
    conn::life::options,
    runtime::{
        endpoint::{self, config, server},
        receive, routing,
    },
    rustls::ServerConfig,
};
use o3::depot::{arena::hash, capacity};
use sark_core::body::credit;

use crate::{
    conn::options::plan,
    manifold::server::{Config, ConfigError},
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

pub struct Setup {
    pub(in crate::manifold::server) protocol: plan::Config,
    pub(in crate::manifold::server) requests: hash::Plan,
    pub(in crate::manifold::server) chunks: capacity::Count,
    pub(in crate::manifold::server) request: credit::Limits,
    pub(in crate::manifold::server) connection: credit::Limits,
}

impl Setup {
    pub fn try_new(config: Config) -> Result<Self, ConfigError> {
        let protocol = plan::Config::new(config.protocol).map_err(ConfigError::Protocol)?;
        let requests =
            hash::Plan::try_from(protocol.stream_plan()).map_err(ConfigError::Requests)?;
        let chunks = capacity::Count::try_from(config.max_connection_body_chunks)
            .map_err(ConfigError::Chunks)?;
        Ok(Self {
            protocol,
            requests,
            chunks,
            request: credit::Limits::new(config.max_request_body_bytes, config.max_body_chunks),
            connection: credit::Limits::new(
                config.max_connection_body_bytes,
                config.max_connection_body_chunks,
            ),
        })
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

impl<const ID: u8> Plan<'static, ID> {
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
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        settings::Resource::include_in(self.endpoint.as_ref(), needs)
    }
}
