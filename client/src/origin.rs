use dope_fiber::resource;
use dope_manifold::{desk, io::layer};
use sark_h1::ask;
use std::{fmt, path};

/// whom a client asks, over TLS or not, and the path before every other
#[derive(Clone, Debug)]
pub struct Origin {
    host: String,
    peer: dope_dns::Target,
    pub(crate) tls: bool,
    pub(crate) base: ask::Base,
    /// the same for a wire that has no text of its own
    pub(crate) far: sark_h2::Base,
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
        let near = path.strip_suffix('/').unwrap_or(path);
        Ok(Self {
            base: ask::Base::new(path, host, "")?,
            far: sark_h2::Base::new(tls, host, near),
            host: host.into(),
            peer,
            tls,
        })
    }
}

impl Origin {
    /// whom a pool `U` dials for it, and how, over HTTP/1.1
    pub fn open<U, T>(
        &self,
        ca: Option<&path::Path>,
        identity: Option<(&path::Path, &path::Path)>,
    ) -> Result<resource::Address<U, T>, crate::Start>
    where
        U: desk::Pool<Own = crate::Own>,
        T: layer::Client,
    {
        use crate::H1;
        self.meet::<H1, U, T>(ca, identity)
    }

    /// the same for the wire `W`, which TLS offers alone
    pub fn meet<W, U, T>(
        &self,
        ca: Option<&path::Path>,
        identity: Option<(&path::Path, &path::Path)>,
    ) -> Result<resource::Address<U, T>, crate::Start>
    where
        W: crate::Wire,
        U: desk::Pool<Own = crate::Own>,
        T: layer::Client,
    {
        use dope::timer::Span;
        let mut tls = None;
        if self.tls {
            use dope_manifold::io::layer::peer::{Peer, Roots, Trust};
            let to = Peer {
                name: &self.peer.host(),
                trust: Trust::Full(Roots::Public(ca)),
                identity,
                alpn: &[W::ALPN],
                ask: None,
            };
            let side = T::side(&to).map_err(crate::Start::Tls)?;
            tls = Some(side.ok_or(crate::Start::Bare)?);
        }
        Ok(resource::Address {
            peer: self.peer.clone(),
            tls,
            own: crate::Own {
                origin: self.clone().into(),
                idle: Span::ms(30_000),
            },
        })
    }
}
