use std::{error, fmt};

/// why a gzip text could not be unpacked
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Broken,
    /// longer than the limit it was given
    Long,
    Memory,
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Broken => "a gzip text is broken",
            Self::Long => "a gzip text is longer than its limit",
            Self::Memory => "no memory to unpack a gzip text",
        })
    }
}

impl error::Error for Fault {}
