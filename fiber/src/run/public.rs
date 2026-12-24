use crate::run;
use dope::{socket::option, timer};
use dope_manifold::io;

/// for a server that anybody may reach
pub enum Public {}

impl run::Policy for Public {
    type Base = Self;

    const PEERS: u32 = <io::Public as io::Pace>::PEERS;
    const IDLE: timer::Span = <io::Public as io::Pace>::IDLE;
    const READ: timer::Span = <io::Public as io::Pace>::READ;
    const TIMEOUT: timer::Span = <io::Public as io::Pace>::WAIT;
    const SEND: timer::Span = <io::Public as io::Pace>::SEND;
    const ALIVE: Option<option::Period> = <io::Public as io::Pace>::ALIVE;
    const LEVEL: i32 = 1;
}
