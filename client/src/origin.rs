use sark_h1::ask;
use std::{fmt, path};

/// whom a client asks, over TLS or not, and the path before every other
#[derive(Clone, Debug)]
pub struct Origin {
    host: String,
    peer: dope_dns::Target,
    tls: bool,
    pub(crate) base: ask::Base,
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scheme = if self.tls { "https" } else { "http" };
        write!(f, "{scheme}://{}", self.host)
    }
}

impl std::str::FromStr for Origin {
    type Err = crate::Start;

    fn from_str(text: &str) -> Result<Self, crate::Start> {
        use o3::proof::width::Given;
        use std::num::NonZeroU16;
        let (scheme, tail) = text.split_once("://").ok_or(crate::Start::Scheme)?;
        let tls = scheme.eq_ignore_ascii_case("https");
        if !tls && !scheme.eq_ignore_ascii_case("http") {
            return Err(crate::Start::Scheme);
        }
        let (usual, port): (NonZeroU16, _) = if tls {
            (Given::<443>::GIVEN, ":443")
        } else {
            (Given::<80>::GIVEN, ":80")
        };
        let (host, path) = tail.split_at(tail.find('/').unwrap_or(tail.len()));
        let peer = dope_dns::Target::parse(host, Some(usual)).map_err(crate::Start::Peer)?;
        let host = host.strip_suffix(port).unwrap_or(host);
        Ok(Self {
            base: ask::Base::new(path, host, "")?,
            host: host.into(),
            peer,
            tls,
        })
    }
}

impl Origin {
    pub fn open(
        &self,
        ca: Option<&path::Path>,
        tls: Option<dope_tls::Client>,
    ) -> Result<(crate::Own, dope_dns::Target), crate::Start> {
        use dope::timer::Span;
        let tls = if !self.tls {
            None
        } else if tls.is_some() {
            tls
        } else {
            use crate::Wrong;
            use dope_tls::{Trust, rustls::pki_types::ServerName};
            let name = ServerName::try_from(self.peer.host()).map_err(|_name| Wrong::Host)?;
            let roots = Trust::public(ca).map_err(crate::Start::Tls)?;
            let config =
                dope_tls::Client::config(roots, &[b"http/1.1"], None).map_err(crate::Start::Tls)?;
            Some(dope_tls::Client::new(config, name))
        };
        let own = crate::Own {
            origin: self.clone().into(),
            tls,
            idle: Span::ms(30_000),
        };
        Ok((own, self.peer.clone()))
    }
}
