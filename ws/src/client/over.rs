use crate::{ask, client};
use dope_manifold::{desk, io::layer};
use std::fmt;

/// how a connection ended
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Over {
    Refused(sark::Status),
    Closed(Option<crate::Close>),
    Fault(client::Fault),
}

impl From<client::Fault> for Over {
    fn from(why: client::Fault) -> Self {
        Self::Fault(why)
    }
}

impl From<ask::Wrong> for Over {
    fn from(why: ask::Wrong) -> Self {
        Self::Fault(client::Fault::Ask(why))
    }
}

impl From<desk::Miss> for Over {
    fn from(why: desk::Miss) -> Self {
        Self::Fault(client::Fault::Link(why))
    }
}

impl From<dope_dns::Fault> for Over {
    fn from(why: dope_dns::Fault) -> Self {
        Self::Fault(client::Fault::Dns(why))
    }
}

impl From<layer::Fault> for Over {
    fn from(why: layer::Fault) -> Self {
        Self::Fault(client::Fault::Tls(why))
    }
}

impl fmt::Display for Over {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(status) => write!(f, "the upgrade was refused with {status}"),
            Self::Closed(Some(code)) => code.fmt(f),
            Self::Closed(None) => f.write_str("WebSocket closed"),
            Self::Fault(why) => why.fmt(f),
        }
    }
}
