mod front;
mod kind;
mod sealed;

pub use front::Front;
pub use kind::Kind;
pub(crate) use sealed::{Heap, Mask};

pub(crate) const SHORT: u8 = 125;
pub(crate) const WORD: u8 = SHORT + 1;
pub(crate) const LONG: u8 = SHORT + 2;
pub(crate) const PONG: usize = 2 + 4 + SHORT as usize;
