use std::{error, fmt};

/// why a text names no door
#[derive(Debug, Eq, PartialEq)]
pub enum Parse {
    Scheme,
    Address,
    Path,
}

impl fmt::Display for Parse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Scheme => "Expected http, https, h1-tls, h2, h2c, h3 or unix.",
            Self::Address => "Expected an IP address or localhost followed by a port.",
            Self::Path => "Expected an absolute socket path after unix:.",
        })
    }
}

impl error::Error for Parse {}
