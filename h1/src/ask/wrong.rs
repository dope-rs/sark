use std::{error, fmt};

/// what a request cannot be
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Wrong {
    Host,
    Path,
    Field,
    Space,
}

impl fmt::Display for Wrong {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Host => "invalid HTTP host",
            Self::Path => "invalid HTTP request target",
            Self::Field => "invalid or reserved HTTP field",
            Self::Space => "the request exceeds its window",
        })
    }
}

impl error::Error for Wrong {}
