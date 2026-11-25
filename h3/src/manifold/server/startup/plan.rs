//! Execution-neutral H3-over-QUIC startup planning.

use std::net::SocketAddr;

use dope::core::driver::settings::{self, claim, errors};
use dope_quic::{
    conn::life::options,
    runtime::{endpoint::{config, server}, receive, routing},
    rustls::ServerConfig,
};

use crate::manifold::server::{
    Config, ConfigError, Setup, startup,
};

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
    ) -> Result<Self, startup::PrepareError> {
        let config = Setup::try_new(app).map_err(startup::PrepareError::Application)?;
        let endpoint =
            server::Plan::new(bind, tls, conn, ep).map_err(startup::PrepareError::Endpoint)?;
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
