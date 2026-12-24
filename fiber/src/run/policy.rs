use dope::{socket::option, timer};

/// how many connections a server takes, and how long it waits for them
pub trait Policy {
    /// what holds for all that is not said
    type Base: Policy;

    /// connections of one worker
    const PEERS: u32 = <Self::Base as Policy>::PEERS;
    /// how long a connection may rest between two requests
    const IDLE: timer::Span = <Self::Base as Policy>::IDLE;
    /// how long a request may stand still that wants more bytes
    const READ: timer::Span = <Self::Base as Policy>::READ;
    /// how long a handler may wait for anything else
    const TIMEOUT: timer::Span = <Self::Base as Policy>::TIMEOUT;
    /// how long the peer may take nothing of an answer
    const SEND: timer::Span = <Self::Base as Policy>::SEND;
    /// how long a peer may be silent before the kernel asks whether he is there
    const ALIVE: Option<option::Period> = <Self::Base as Policy>::ALIVE;
    /// of gzip
    const LEVEL: i32 = <Self::Base as Policy>::LEVEL;
}
