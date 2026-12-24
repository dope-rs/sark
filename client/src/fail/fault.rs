use dope_manifold::{desk, io::layer};
use sark::press;
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    Ask(crate::Wrong),
    Json,
    Full(usize),
    Wire(sark::Refusal),
    Switch,
    Cut,
    Limit(u32),
    Coding,
    Gzip(press::Fault),
    Link(desk::Miss),
    Dns(dope_dns::Fault),
    Tls(layer::Fault),
    /// it speaks no HTTP/2
    Alpn,
    /// it gave this request up, and says why
    Reset(sark_h2::Code),
    Late,
    Status(sark::Status),
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ask(why) => return why.fmt(f),
            Self::Json => "could not encode the request as JSON",
            Self::Full(n) => return write!(f, "more than {n} simultaneous HTTP requests"),
            Self::Wire(sark::Refusal::Head) => {
                use sark::head::LIMIT;
                return write!(f, "the head of the answer is longer than {LIMIT} bytes");
            }
            Self::Wire(why) => return write!(f, "invalid HTTP response ({why})"),
            Self::Switch => "the peer switched protocols",
            Self::Cut => "the upload ended before it was sent in full",
            Self::Limit(n) => {
                return write!(
                    f,
                    "the answer is longer than {n} bytes, `.limit(n)` takes more"
                );
            }
            Self::Coding => "unsupported HTTP coding",
            Self::Gzip(why) => return why.fmt(f),
            Self::Link(why) => return why.fmt(f),
            Self::Dns(why) => return why.fmt(f),
            Self::Tls(why) => return why.fmt(f),
            Self::Alpn => "the peer does not speak HTTP/2",
            Self::Reset(why) => return write!(f, "the peer gave it up, {why}"),
            Self::Late => "the request timed out",
            Self::Status(status) => return write!(f, "the answer was {status}"),
        })
    }
}

impl From<sark::Refusal> for Fault {
    fn from(why: sark::Refusal) -> Self {
        Self::Wire(why)
    }
}
