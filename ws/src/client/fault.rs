use crate::ask;
use dope_manifold::{desk, io::layer};
use std::fmt;

/// why a connection has not come about, or was lost
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    Link(desk::Miss),
    Dns(dope_dns::Fault),
    Tls(layer::Fault),
    Late,
    Number,
    Ask(ask::Wrong),
    Wire(sark::Refusal),
    Upgrade,
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Link(why) => return why.fmt(f),
            Self::Dns(why) => return why.fmt(f),
            Self::Tls(why) => return why.fmt(f),
            Self::Late => "the peer did not answer the upgrade in time",
            Self::Number => "nobody has said how many connections its group holds",
            Self::Ask(why) => return why.fmt(f),
            Self::Wire(why) => return write!(f, "invalid answer to the upgrade ({why})"),
            Self::Upgrade => "the answer agrees to no WebSocket of ours",
        })
    }
}
