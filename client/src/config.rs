use dope_fiber::resource;
use std::{num, path, time};

#[derive(Clone)]
pub struct Config {
    pub(crate) origin: crate::Origin,
    pub ca: Option<path::PathBuf>,
    pub tls: Option<dope_tls::Client>,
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
            tls: None,
            max_connections: None,
            idle: time::Duration::from_secs(30),
        })
    }
}

impl Config {
    pub fn run<S: dope_fiber::Service<Input = crate::Client>>(
        &self,
        service: S,
    ) -> Result<S::Output, resource::Error<crate::Start>> {
        use dope::native::Engine;
        use dope_manifold::log::Stderr;
        service.run::<Engine, Stderr, 2>(self)
    }
}
