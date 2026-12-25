use dope_fiber::resource;
use std::{num, path, time};

/// `https://` wants a TLS that the pool names, as in `fiber::Over<sark_client::Client, dope_tls::Rustls>`
#[derive(Clone)]
pub struct Config {
    pub(crate) origin: crate::Origin,
    /// whom to trust in place of those that browsers know
    pub ca: Option<path::PathBuf>,
    /// our own certificate and its key, for a peer that asks for one
    pub identity: Option<(path::PathBuf, path::PathBuf)>,
    /// of all workers together; `None`: each worker has 64 over HTTP/1.1, 2 over HTTP/2, the second to take over
    pub max_connections: Option<num::NonZeroU32>,
    /// how long a connection may lie idle, if its peer names no time; `Duration::MAX`: for ever
    pub idle: time::Duration,
}

impl std::str::FromStr for Config {
    type Err = crate::Start;

    fn from_str(url: &str) -> Result<Self, Self::Err> {
        Ok(Self {
            origin: url.parse()?,
            ca: None,
            identity: None,
            max_connections: None,
            idle: time::Duration::from_secs(30),
        })
    }
}

impl Config {
    pub fn run<S>(&self, service: S) -> Result<S::Output, resource::Error<crate::Start>>
    where
        S: dope_fiber::Service<Input: resource::Reach<Pool = crate::Client>>,
    {
        use dope::native::Engine;
        use dope_manifold::log::Stderr;
        service.run::<Engine, Stderr, 2>(self)
    }
}
