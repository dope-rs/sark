use dope_dns::invalid;
use dope_manifold::io::layer;
use dope_sys::kernel;
use std::{error, fmt};

#[derive(Debug)]
pub enum Start {
    Scheme,
    Peer(invalid::Target),
    Ask(crate::Wrong),
    Tls(layer::Refused),
    /// `https://` at a pool that names no TLS
    Bare,
    Resolve(dope::Parse),
    Native(kernel::Error),
}

impl From<crate::Wrong> for Start {
    fn from(why: crate::Wrong) -> Self {
        Self::Ask(why)
    }
}

impl From<dope::Parse> for Start {
    fn from(cause: dope::Parse) -> Self {
        Self::Resolve(cause)
    }
}

impl From<kernel::Error> for Start {
    fn from(cause: kernel::Error) -> Self {
        Self::Native(cause)
    }
}

impl fmt::Display for Start {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Scheme => "an HTTP origin must start with http:// or https://",
            Self::Peer(why) => return why.fmt(f),
            Self::Ask(why) => return why.fmt(f),
            Self::Tls(error) => return error.fmt(f),
            Self::Bare => {
                "https:// needs a TLS at its pool, as in fiber::Over<sark_client::Client, dope_tls::Rustls>"
            }
            Self::Resolve(error) => return write!(f, "cannot resolve the HTTP host ({error})"),
            Self::Native(error) => return error.fmt(f),
        })
    }
}

impl error::Error for Start {}
