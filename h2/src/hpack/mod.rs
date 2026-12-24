//! the lines of a head in the code of RFC 7541

use sark::pack;

mod begun;
mod decoder;
mod encoder;
mod facts;
mod far;
mod held;
mod limit;
mod lines;
mod name;
mod room;
mod rows;
mod table;
mod way;

pub(crate) use begun::Begun;
pub(crate) use decoder::Decoder;
pub(crate) use encoder::Encoder;
pub(crate) use facts::{Facts, Free};
pub(crate) use far::Far;
pub(crate) use held::Held;
pub(crate) use limit::Limit;
pub(crate) use lines::Lines;
pub(crate) use name::Name;
pub(crate) use room::Room;
pub(crate) use rows::Rows;
pub(crate) use table::Table;
pub(crate) use way::Way;

/// a head that says more than this ends its connection
pub(crate) const MOST: usize = pack::rows::Entry::MOST;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    Broken,
    Calm,
}

impl From<pack::rows::Fault> for Fault {
    fn from(fault: pack::rows::Fault) -> Self {
        match fault {
            pack::rows::Fault::Long => Self::Calm,
            _ => Self::Broken,
        }
    }
}
