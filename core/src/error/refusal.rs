use crate::{head, reply, request};
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    Bad,
    Wrong(request::Wrong),
    Missing,
    Method(crate::Allow),
    Accept,
    Slow,
    Large,
    Media,
    Expect,
    Upgrade,
    Often(u32),
    Head,
    Unknown,
    Busy,
    Version,
}

impl Refusal {
    pub const fn status(self) -> crate::Status {
        match self {
            Self::Bad => crate::Status::BAD_REQUEST,
            Self::Wrong(wrong) if wrong.cause.is_broken() => crate::Status::BAD_REQUEST,
            Self::Wrong(request::Wrong {
                cause: request::Invalid::Auth,
                ..
            }) => crate::Status::UNAUTHORIZED,
            Self::Wrong(_) => crate::Status::UNPROCESSABLE_CONTENT,
            Self::Missing => crate::Status::NOT_FOUND,
            Self::Method(_) => crate::Status::METHOD_NOT_ALLOWED,
            Self::Accept => crate::Status::NOT_ACCEPTABLE,
            Self::Slow => crate::Status::REQUEST_TIMEOUT,
            Self::Large => crate::Status::CONTENT_TOO_LARGE,
            Self::Media => crate::Status::UNSUPPORTED_MEDIA_TYPE,
            Self::Expect => crate::Status::EXPECTATION_FAILED,
            Self::Upgrade => crate::Status::UPGRADE_REQUIRED,
            Self::Often(_) => crate::Status::TOO_MANY_REQUESTS,
            Self::Head => crate::Status::REQUEST_HEADER_FIELDS_TOO_LARGE,
            Self::Unknown => crate::Status::NOT_IMPLEMENTED,
            Self::Busy => crate::Status::SERVICE_UNAVAILABLE,
            Self::Version => crate::Status::HTTP_VERSION_NOT_SUPPORTED,
        }
    }

    /// both in one: only who refuses lays its way out into memory
    #[cold]
    #[inline(never)]
    fn say<C: reply::Carrier, H: reply::Headers>(
        (refusal, out): (Self, reply::Out<'_, C, H>),
    ) -> reply::Sent {
        use crate::{Response as _, Text};
        let out = out.status(refusal.status());
        match refusal {
            Self::Wrong(request::Wrong {
                cause: request::Invalid::Auth,
                ..
            }) => out.blank(),
            Self::Wrong(wrong) => Text(("invalid ", wrong.name)).send(out),
            Self::Method(allow) => out.with(allow).blank(),
            Self::Upgrade => {
                let can_turn = const {
                    use crate::reply::Wire;
                    matches!(C::WIRE, Wire::One)
                };
                if can_turn {
                    out.with(Socket).blank()
                } else {
                    out.status(crate::Status::BAD_REQUEST).blank()
                }
            }
            Self::Often(seconds) => out.with(After(seconds)).blank(),
            _ => out.blank(),
        }
    }
}

/// what is wrong with a message
impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bad => f.write_str("it breaks the rules of HTTP"),
            Self::Head => {
                use crate::head::LIMIT;
                write!(f, "its head is longer than {LIMIT} bytes")
            }
            Self::Version => f.write_str("its version is neither 1.1 nor 1.0"),
            _ => self.status().fmt(f),
        }
    }
}

impl From<request::Wrong> for Refusal {
    fn from(wrong: request::Wrong) -> Self {
        Self::Wrong(wrong)
    }
}

impl reply::Response for Refusal {
    const SAYS: bool = true;

    #[inline(always)]
    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        Self::say((self, out))
    }
}

struct After(u32);

impl reply::Headers for After {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.field(
            const { &reply::Field::new(head::Name::new("retry-after")) },
            &self.0,
        );
    }
}

struct Socket;

impl reply::Headers for Socket {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        lines.field(
            const { &reply::Field::new(head::Name::new("upgrade")) },
            "websocket",
        );
        lines.field(
            const { &reply::Field::new(head::Name::new("sec-websocket-version")) },
            &13u8,
        );
        lines.field(
            const { &reply::Field::new(head::Name::new("connection")) },
            "upgrade",
        );
    }
}
