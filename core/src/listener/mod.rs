mod parse;

pub(super) use parse::Parse;
use std::{fmt, net, path};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Listener {
    Http(net::SocketAddr),
    Https(net::SocketAddr),
    H1(net::SocketAddr),
    H2(net::SocketAddr),
    H2c(net::SocketAddr),
    H3(net::SocketAddr),
    Unix(path::PathBuf),
}

impl Listener {
    pub const fn alpn(&self) -> &'static [&'static [u8]] {
        match self {
            Self::Https(_) => &[b"h2", b"http/1.1"],
            Self::H1(_) => &[b"http/1.1"],
            Self::H2(_) => &[b"h2"],
            Self::H3(_) => &[b"h3"],
            Self::Http(_) | Self::H2c(_) | Self::Unix(_) => &[],
        }
    }
}

/// as it is read
impl fmt::Display for Listener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (scheme, addr) = match self {
            Self::Http(addr) => ("http", addr),
            Self::Https(addr) => ("https", addr),
            Self::H1(addr) => ("h1-tls", addr),
            Self::H2(addr) => ("h2", addr),
            Self::H2c(addr) => ("h2c", addr),
            Self::H3(addr) => ("h3", addr),
            Self::Unix(path) => return write!(f, "unix:{}", path.display()),
        };
        write!(f, "{scheme}://{addr}")
    }
}

impl std::str::FromStr for Listener {
    type Err = Parse;

    fn from_str(text: &str) -> Result<Self, Parse> {
        if let Some(path) = text.strip_prefix("unix:") {
            if !path.starts_with('/') || path.len() == 1 || path.contains('\0') {
                return Err(Parse::Path);
            }
            return Ok(Self::Unix(path.into()));
        }
        let (scheme, addr) = text.split_once("://").ok_or(Parse::Scheme)?;
        let address = || {
            if let Some(port) = addr.strip_prefix("localhost:") {
                use std::net::Ipv4Addr;
                let port = port.parse::<u16>().map_err(|_cause| Parse::Address)?;
                Ok(net::SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
            } else {
                addr.parse().map_err(|_cause| Parse::Address)
            }
        };
        Ok(match scheme {
            "http" => Self::Http(address()?),
            "https" => Self::Https(address()?),
            "h1-tls" => Self::H1(address()?),
            "h2" => Self::H2(address()?),
            "h2c" => Self::H2c(address()?),
            "h3" => Self::H3(address()?),
            _ => return Err(Parse::Scheme),
        })
    }
}
