use std::result;

mod code;
mod control;
mod front;
mod plan;
mod qpack;
mod server;
mod talk;

pub(crate) use control::Control;
pub(crate) use front::{Front, Kind};
pub(crate) use plan::Plan;

pub use code::Code;
pub use server::Server;
pub use talk::Talk;

/// the requests of a peer that may be open at once, and its streams of one way
const OPEN: [u16; 2] = [100, 8];
/// both of them; the stream of ours comes on top
pub const STREAMS: usize = OPEN[0] as usize + OPEN[1] as usize;

pub(crate) type Result<T> = result::Result<T, Code>;
