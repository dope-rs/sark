use std::fmt;

/// why a stream or its connection ends, RFC 9113 7
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Code {
    Done,
    Protocol,
    Internal,
    Flow,
    Settings,
    Closed,
    Size,
    Refused,
    Cancel,
    Compression,
    Connect,
    Calm,
    Security,
    Http11,
}

impl From<u32> for Code {
    /// one that nobody knows is a fault of the peer's own, RFC 9113 7
    fn from(code: u32) -> Self {
        match code {
            0 => Self::Done,
            1 => Self::Protocol,
            3 => Self::Flow,
            4 => Self::Settings,
            5 => Self::Closed,
            6 => Self::Size,
            7 => Self::Refused,
            8 => Self::Cancel,
            9 => Self::Compression,
            10 => Self::Connect,
            11 => Self::Calm,
            12 => Self::Security,
            13 => Self::Http11,
            _ => Self::Internal,
        }
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Done => "no error",
            Self::Protocol => "a fault in the protocol",
            Self::Internal => "a fault of its own",
            Self::Flow => "more than a window allows",
            Self::Settings => "settings that nobody confirmed",
            Self::Closed => "a stream that was closed",
            Self::Size => "a frame of a wrong size",
            Self::Refused => "refused before it was looked at",
            Self::Cancel => "cancelled",
            Self::Compression => "a head that nobody can read",
            Self::Connect => "a tunnel that broke",
            Self::Calm => "asked for calm",
            Self::Security => "TLS that is too weak",
            Self::Http11 => "wants HTTP/1.1",
        })
    }
}
