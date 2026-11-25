//! Socket-free H3 startup ownership.
use std::marker;

use dope::core::driver::settings::{self, claim, errors};
use dope_quic::{
    conn::life::options,
    errors::Connect,
    runtime::{embedded::{plan, server}, receive},
    rustls::ServerConfig,
};
use crate::manifold::server::{Config, ConfigError, Setup};

#[derive(Debug)]
pub enum PrepareError {
    Application(ConfigError),
    Transport(Connect),
}

#[derive(Debug)]
pub enum BindError<E> {
    Application(E),
    Transport(server::BindError),
}

/// Validated H3 server authority for a socket-free QUIC component.
#[must_use = "an embedded H3 plan must be bound to its generated application"]
pub struct Embedded<const ID: u8, R: receive::Policy = receive::Retained> {
    pub quic: server::Plan<ID>,
    pub config: Setup,
    receive: marker::PhantomData<fn() -> R>,
}

impl<const ID: u8, R: receive::Policy> Embedded<ID, R> {
    pub fn try_new(
        tls: ServerConfig,
        conn: options::Options,
        plan: plan::Plan,
        app: Config,
    ) -> Result<Self, PrepareError> {
        let config = Setup::try_new(app).map_err(PrepareError::Application)?;
        let quic = server::Plan::new(tls, conn, plan).map_err(PrepareError::Transport)?;
        Ok(Self {
            quic,
            config,
            receive: marker::PhantomData,
        })
    }
}

impl<const ID: u8, R: receive::Policy> settings::Resource for Embedded<ID, R> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.quic.include_in(needs)
    }
}
