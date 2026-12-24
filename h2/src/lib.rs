//! HTTP/2, RFC 9113: one connection from its frames to the pages of a program, and the same from the side that asks

mod ask;
mod code;
mod fault;
mod frame;
mod hpack;
mod line;
mod plan;
mod preface;
mod roll;
mod server;
mod settings;
mod shared;
mod talk;
mod waits;
mod wave;
mod window;

pub(crate) use fault::Fault;
pub(crate) use frame::{Frame, Front};
pub(crate) use hpack::Encoder;
pub(crate) use line::Line;
pub(crate) use plan::Plan;
pub(crate) use roll::Roll;
pub(crate) use settings::Settings;
pub(crate) use talk::{State, Went};
pub(crate) use waits::{Held, Parts, Wait};
pub(crate) use wave::Wave;
pub(crate) use window::{Cap, Come, Size};

pub use ask::{base::Base, block::Block, client::Client, cut::Cut, event::Event};
pub use code::Code;
pub use preface::Preface;
pub use server::Server;
pub use shared::Shared;
pub use talk::Talk;
pub use waits::Waits;

/// so many streams may be open at once
pub const STREAMS: usize = 100;
/// so much of a body may come before we have said more
pub(crate) const GRANT: u32 = sark::Pile::FREE as u32;
/// and so much of all bodies of a connection together
pub(crate) const BUDGET: u32 = 8 << 20;
/// what the send buffer of a connection holds: its page has 64 KiB with a head of 256 bytes
const SENDS: usize = (64 << 10) - 256;
/// room for the longest frame that is written without a body
const ROOM: usize = 1 << 10;

const _: () = assert!(STREAMS <= u8::MAX as usize);
