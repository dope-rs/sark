//! the lines of a head in the code of RFC 7541

use sark::pack::rows;

mod begun;
mod decoder;
mod encoder;
mod table;

pub(crate) use begun::Begun;
pub(crate) use decoder::Decoder;
pub(crate) use encoder::Encoder;
pub(crate) use table::Table;

/// a head that says more than this ends its connection
pub(crate) const MOST: usize = rows::Entry::MOST;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    Broken,
    Calm,
}

impl From<rows::Fault> for Fault {
    fn from(fault: rows::Fault) -> Self {
        match fault {
            rows::Fault::Long => Self::Calm,
            _ => Self::Broken,
        }
    }
}
