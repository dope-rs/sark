mod door;
mod far;
mod pipe;
mod talk;

use std::time;

pub use door::Door;
pub use far::Far;
pub use pipe::Pipe;
pub use talk::Talk;

/// what has not come by then never comes; nothing that is well takes so long
pub const LATE: time::Duration = time::Duration::from_secs(60);
