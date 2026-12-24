//! HTTP/1.1 for sark: its server, and what a client writes and reads

mod after;
pub mod ask;
mod body;
mod echo;
mod head;
mod plan;
mod server;
mod talk;

pub use after::After;
pub use body::{Body, chunk::Chunk, chunks::Chunks};
pub(crate) use echo::Echo;
pub(crate) use head::{Fault, Front, Names, Reader, Short};
pub use head::{Head, said::Said};
pub(crate) use plan::Plan;
pub use server::Server;
pub(crate) use talk::{Site, State, Went};
