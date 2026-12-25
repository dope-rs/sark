use dope_fiber::resource;
use std::{num, path, time};

/// `https://` wants a TLS that the pool names, as in `fiber::Over<client::Client, dope_tls::Rustls>`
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
    /// runs it for a `main`: a start that failed and a program that failed are one `Exit`
    pub fn run<S, T, E>(&self, service: S) -> Result<T, dope_fiber::Exit>
    where
        S: dope_fiber::Service<Input: resource::Reach<Pool = crate::Client>, Output = Result<T, E>>,
        E: Into<dope_fiber::Exit>,
    {
        use dope::native::Engine;
        use dope_manifold::log::Stderr;
        let end = service.run::<Engine, Stderr, 2>(self)?;
        end.map_err(Into::into)
    }
}
