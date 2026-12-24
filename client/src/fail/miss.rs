use dope_manifold::{
    desk,
    io::{self, layer},
};
use std::{error, fmt};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Miss {
    Unsent(crate::Fault),
    Open(crate::Fault),
}

impl From<desk::Miss> for Miss {
    fn from(why: desk::Miss) -> Self {
        match why {
            desk::Miss::Long => Self::Open(crate::Fault::Limit(u32::MAX)),
            // it has come, and there was no place for it
            desk::Miss::Full => Self::Open(crate::Fault::Link(why)),
            _ => Self::Unsent(crate::Fault::Link(why)),
        }
    }
}

impl From<io::Cause<&crate::Fault>> for Miss {
    fn from(cause: io::Cause<&crate::Fault>) -> Self {
        use sark::Refusal;
        match cause {
            io::Cause::Native(code) => desk::Miss::Refused(code).into(),
            io::Cause::Late => Self::Unsent(crate::Fault::Late),
            io::Cause::Protocol(why) => Self::Unsent(*why),
            io::Cause::Full => Self::Unsent(Refusal::Head.into()),
            _ => desk::Miss::Lost.into(),
        }
    }
}

impl From<crate::Wrong> for Miss {
    fn from(why: crate::Wrong) -> Self {
        Self::Unsent(crate::Fault::Ask(why))
    }
}

impl From<dope_dns::Fault> for Miss {
    fn from(why: dope_dns::Fault) -> Self {
        Self::Unsent(crate::Fault::Dns(why))
    }
}

impl From<layer::Fault> for Miss {
    fn from(why: layer::Fault) -> Self {
        Self::Unsent(crate::Fault::Tls(why))
    }
}

impl fmt::Display for Miss {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsent(why) => write!(f, "request was not sent ({why})"),
            Self::Open(why) => write!(f, "the request was sent ({why})"),
        }
    }
}

impl error::Error for Miss {}

impl Miss {
    pub(crate) fn is_away(self) -> bool {
        let (Self::Unsent(why) | Self::Open(why)) = self;
        match why {
            crate::Fault::Link(_)
            | crate::Fault::Dns(_)
            | crate::Fault::Late
            | crate::Fault::Reset(_)
            | crate::Fault::Tls(_) => true,
            crate::Fault::Status(status) => matches!(status.code().get(), 429 | 502..=504),
            _ => false,
        }
    }
}
