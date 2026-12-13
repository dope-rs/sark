use dope_quic::{
    config::Ext as _,
    conn::life::options,
    dope_tls,
    runtime::{
        endpoint::{self, server::Plan},
        mux::manage,
        receive, routing,
    },
    rustls::{
        self, ServerConfig,
        pki_types::{CertificateDer, PrivateKeyDer, pem, pem::PemObject as _},
    },
};
use sark_h3::manifold::server::{Config, ConfigError, startup};
use std::{num::NonZero, path::Path};

#[derive(Debug)]
pub enum Error {
    Certificates(pem::Error),
    EmptyCertificates,
    PrivateKey(pem::Error),
    MissingPrivateKey,
    MultiplePrivateKeys,
    Config(dope_tls::Error),
    Identity(rustls::Error),
}

#[derive(Debug)]
pub enum PlanError {
    Application(ConfigError),
    Transport(startup::TransportError),
    Endpoint(endpoint::PlanError),
    Segmentation(manage::GsoError),
}

pub trait Ext: Sized {
    fn load(cert: &Path, key: &Path, alpn: &[u8]) -> Result<Self, Error>;

    fn h2(&self) -> Result<Self, Error>;

    fn quic<'g, const ID: u8, S: routing::Socket + 'g>(
        self,
        socket: S,
        capacity: NonZero<usize>,
        app: Config,
        security: options::Security,
    ) -> Result<startup::Plan<'g, ID, receive::Retained, S::Route>, PlanError>;
}

impl Ext for ServerConfig {
    fn load(cert: &Path, key: &Path, alpn: &[u8]) -> Result<Self, Error> {
        let certs = CertificateDer::pem_file_iter(cert)
            .map_err(Error::Certificates)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Error::Certificates)?;
        if certs.is_empty() {
            return Err(Error::EmptyCertificates);
        }
        let mut keys = PrivateKeyDer::pem_file_iter(key).map_err(Error::PrivateKey)?;
        let key = keys
            .next()
            .transpose()
            .map_err(Error::PrivateKey)?
            .ok_or(Error::MissingPrivateKey)?;
        if keys
            .next()
            .transpose()
            .map_err(Error::PrivateKey)?
            .is_some()
        {
            return Err(Error::MultiplePrivateKeys);
        }
        drop(keys);
        let mut config = Self::try_tls13()
            .map_err(Error::Config)?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(Error::Identity)?;
        config.alpn_protocols = vec![alpn.to_vec()];
        Ok(config)
    }

    fn h2(&self) -> Result<Self, Error> {
        let mut config = Self::try_tls13()
            .map_err(Error::Config)?
            .with_no_client_auth()
            .with_cert_resolver(self.cert_resolver.clone());
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(config)
    }

    fn quic<'g, const ID: u8, S: routing::Socket + 'g>(
        self,
        socket: S,
        capacity: NonZero<usize>,
        app: Config,
        security: options::Security,
    ) -> Result<startup::Plan<'g, ID, receive::Retained, S::Route>, PlanError> {
        let setup = startup::Setup::try_new(app).map_err(PlanError::Application)?;
        let (options, config) = setup
            .transport(capacity, security)
            .map_err(PlanError::Transport)?;
        let endpoint =
            Plan::<ID>::new(socket, self, options, config).map_err(PlanError::Endpoint)?;
        startup::Plan::native(endpoint, setup).map_err(PlanError::Segmentation)
    }
}
